"""AI delegate lifecycle management.

Bundles the atomic create-delegate flow + the read/update/
deactivate helpers that back the ``/api/ai-delegates`` routes.
Creation is the load-bearing path: a single DB transaction
inserts the :class:`~snapper.data.models.User` row (with
``role=AI_DELEGATE`` and ``created_by_user_public_id`` pointing
at the creating operator) and the per-delegate
:class:`~snapper.data.models.UserTradingCaps` row. The minted
access JWT is long-lived (~3 months) and lives only in the
client; Snapper does not store it.
"""

import asyncio
import secrets
import uuid
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from typing import ClassVar
from uuid import uuid7

import bcrypt
from loguru import logger
from sqlalchemy import Select
from sqlalchemy import and_
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.api.schemas.ai_delegates import DelegateCapsBody
from snapper.api.schemas.ai_delegates import DelegateCapsUpdateBody
from snapper.api.schemas.ai_delegates import DelegateCreateBody
from snapper.api.schemas.ai_delegates import DelegateCreatedPayload
from snapper.api.schemas.ai_delegates import DelegateRead
from snapper.application.ai_delegates.oauth_authority import lock_oauth_operator
from snapper.application.ai_delegates.oauth_authority import lock_oauth_owner
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.permissions import has_effective_permission
from snapper.auth.domain.roles import AI_REVIEW_PRINCIPAL_ROLES
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.auth.tokens import TOKEN_TYPE_ACCESS
from snapper.auth.tokens import TokenManager
from snapper.auth.tokens import hash_token
from snapper.config.ai_principal_limits import DELEGATE_LIMIT
from snapper.config.ai_principal_limits import load_ai_principal_limit
from snapper.core.json_types import JsonObject
from snapper.data.models import AiDelegate
from snapper.data.models import OAuthGrant
from snapper.data.models import User
from snapper.data.models import UserActiveToken
from snapper.data.models import UserOperatorMembership
from snapper.data.models import UserTradingCaps
from snapper.data.repository import Repository
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import close_and_insert
from snapper.data.repository import where_active
from snapper.data.repository import where_active_now
from snapper.mcp.oauth.scopes import INITIAL_OAUTH_SCOPE_CEILING
from snapper.mcp.oauth.scopes import permissions_for_oauth_scopes
from snapper.mcp.oauth.scopes import validate_oauth_scopes
from snapper.mcp.oauth.transaction import OAuthTransaction
from snapper.messaging.infrastructure.publisher import SequenceTracker


def _now_for_join() -> datetime:
    """Return the current UTC time used in JOIN-level temporal predicates."""
    return datetime.now(UTC)


_DELEGATES_TOPIC = "ai_delegates"


class OAuthGrantReplacementRequiredError(ValueError):
    """Require explicit consent to replace a different resource or scope set."""


class DelegateNotFoundError(Exception):
    """Raised when the requested delegate doesn't exist OR isn't owned by the caller."""


class DelegateProliferationError(Exception):
    """Raised when the owner reaches the configured active delegate limit."""


class DelegateLabelConflictError(Exception):
    """Raised when the normalised username derived from the label already exists."""


class DelegateOperatorBindingError(Exception):
    """Raised when the delegate cannot be bound to a valid operator.

    The delegate MUST carry a
    ``UserOperatorMembership`` row so its minted tokens decode with
    ``operator_public_ids`` populated; otherwise the MCP
    wallet-scope gate rejects every write. Triggered when
        the caller chose an ``operator_public_id`` outside their
          own authenticated set (cross-operator spoof attempt), or
        the caller has NO primary operator AND did not specify
          one explicitly (ambiguous delegate scope).
    Route handler maps this to HTTP 422 with a ``detail`` that
    names the offending operator so clients can self-correct.
    """


class InvalidOwnerPrincipalError(Exception):
    """Raised when the caller's principal is missing a usable ``user_public_id``.

    A legacy / misconfigured token whose
    ``user_public_id`` decodes to an empty string must not be
    allowed to create a delegate with ``created_by_user_public_id=""``
    that would make every other blank-ID principal see the
    delegate. We fail-closed at the service boundary so the route
    can surface a clean 401 instead of silently minting ownerless
    rows.
    """


@dataclass(slots=True, frozen=True)
class OAuthDelegateRequest:
    """Input required to resolve one idempotent OAuth delegate binding.

    Attributes:
        client_id: Pre-registered OAuth client identifier.
        resource: Exact protected-resource URL.
        scopes: Requested OAuth scope grant.
        operator_public_id: Optional explicit operator binding.
        label: Human-readable delegate label used only on first creation.
        replace_existing_grant: Whether consent may replace a different binding.
        scope_ceiling: Ceiling from ``oauth_scope_ceiling``; read-only by default.
    """

    client_id: str
    resource: str
    scopes: tuple[str, ...]
    operator_public_id: str | None = None
    label: str = "chatgpt"
    replace_existing_grant: bool = False
    scope_ceiling: frozenset[str] = INITIAL_OAUTH_SCOPE_CEILING


@dataclass(slots=True, frozen=True)
class OAuthDelegateIdentity:
    """OAuth delegate and grant identities without any legacy PAT.

    Attributes:
        delegate: Public delegate projection.
        principal: Principal used to mint short-lived OAuth access tokens.
        grant_public_id: Stable public identity of the backing OAuth grant.
        owner_can_read_account: Current owner's eligibility to delegate account reads.
    """

    delegate: DelegateRead
    principal: AuthPrincipal
    grant_public_id: str
    owner_can_read_account: bool = False


@dataclass(slots=True, frozen=True)
class _DelegateIdentityCreateRequest:
    """Internal transaction input for one delegate identity insertion."""

    owner: AuthPrincipal
    body: DelegateCreateBody
    bound_operator_public_id: str
    now: datetime


@dataclass(slots=True, frozen=True)
class _DelegateIdentityBundle:
    """Rows and projections produced before credential issuance."""

    user_row: User
    caps_row: UserTradingCaps
    principal: AuthPrincipal
    delegate: DelegateRead


class DelegateService:
    """Create + manage AI delegates owned by an operator."""

    _owner_locks: ClassVar[dict[str, asyncio.Lock]] = {}
    """In-process serialization for the proliferation guard + insert.

    The count-then-insert path can race under concurrent
    ``POST /api/ai-delegates`` calls. This map keys
    ``owner_public_id`` to a per-owner :class:`asyncio.Lock` so each
    create operation serializes inside one Python process before DB
    round trips. Cross-process races are still guarded by the
    transactional row lock in :meth:`_guard_proliferation`.

    The dict is a class-level attribute so the lock survives
    across :class:`DelegateService` instances in the same process
    (FastAPI spawns a fresh service per request).
    """

    def __init__(
        self,
        repository: Repository,
        token_manager: TokenManager,
        tracker: SequenceTracker | None = None,
    ) -> None:
        """Wire the service dependencies.

        Args:
            repository: Active SQLAlchemy repository. The service
                opens a single transactional scope per mutating
                call so create/update flows are atomic.
            token_manager: Singleton used to mint + decode the
                delegate's access/refresh pair in
                :meth:`create_delegate`.
            tracker: Optional sequence tracker for DB provenance.
                Each instance allocates its own so tests can
                inject a deterministic one.
        """
        self.repository = repository
        self.token_manager = token_manager
        self._tracker = tracker or SequenceTracker()

    @classmethod
    def _get_owner_lock(cls, owner_public_id: str) -> asyncio.Lock:
        """Return (and lazily create) the per-owner proliferation lock.

        Args:
            owner_public_id: UUID of the creating operator.

        Returns:
            The shared :class:`asyncio.Lock` for this owner. Every
            in-process create call for this owner will acquire the
            same lock, serialising the guard + insert sequence.
        """
        lock = cls._owner_locks.get(owner_public_id)
        if lock is None:
            lock = asyncio.Lock()
            cls._owner_locks[owner_public_id] = lock
        return lock

    async def create_delegate(
        self,
        owner: AuthPrincipal,
        body: DelegateCreateBody,
    ) -> DelegateCreatedPayload:
        """Atomically mint a new AI delegate + trading caps + access token.

        Steps (all in one transaction)
            1. Resolve + validate the target operator binding via
               :meth:`_resolve_operator_binding` so the delegate
               inherits a concrete ``operator_public_id`` the
               caller is authorised to act AS.
            2. Derive a unique username ``ai-<slug>-<suffix>`` from
               ``body.label`` — retries with a fresh suffix on
               collision up to a small bound.
            3. Insert the :class:`User` row with
               ``role=AI_DELEGATE``
               ``is_active=True``, and
               ``created_by_user_public_id`` pointing at
               ``owner.user_public_id`` so the per-owner listing
               query can filter cheaply via the migration-0012
               ``ix_users_created_by_user_public_id`` index.
            4. Insert the :class:`UserTradingCaps` row with the
               operator-supplied caps (or all-``None`` for
               "inherit defaults").
            5. Insert the :class:`UserOperatorMembership` row with
               ``is_primary=True`` so the delegate has a single
               canonical operator scope — the refresh round-trip
               can later re-resolve identical
               ``operator_public_ids`` from DB.
            6. Mint a single long-lived personal access token via
               :meth:`TokenManager.create_delegate_access_token`.
               A delegate gets NO refresh credential: it cannot
               run a browser rotation round-trip, and a refresh
               token in a bridge config would be a second
               long-lived credential with frozen claims. The
               principal passed in carries
               ``operator_public_ids=[bound]`` so the minted JWT
               decodes with populated operator scope and
               :func:`~snapper.mcp.auth.validate_user_wallet_scope`
               admits the delegate's first write call.
            7. Insert the one ``user_active_tokens`` row, typed
               :data:`~snapper.auth.tokens.TOKEN_TYPE_ACCESS`, so
               ``verify_token_with_db`` admits it on the next
               request. That row is the ONLY record of what this
               credential was minted as — the JWT carries no
               purpose claim — so the type written here is what
               every transport later enforces.
        If any step raises, the outer ``async with session`` rolls
        back — no partial User row, no orphan caps, no membership
        without a User, no phantom tokens.

        Args:
            owner: Principal granted AI-integration management; the route's
                permission dependency enforces the capability.
            body: Parsed :class:`DelegateCreateBody` with the
                human-readable label + optional caps.

        Returns:
            :class:`DelegateCreatedPayload` with the delegate's
            read projection + the access/refresh JWT pair. The
            tokens are surfaced EXACTLY ONCE (no re-serve).

        Raises:
            DelegateLabelConflictError: If a unique username can't
                be derived from the label within the retry bound.
            InvalidOwnerPrincipalError: If the caller's principal
                does not carry a usable ``user_public_id``.
            DelegateOperatorBindingError: If
                ``body.operator_public_id`` is outside the caller's
                claim set OR no explicit binding is given and the
                caller has no primary operator.
            DelegateProliferationError: If the owner has reached their active delegate limit.
        """
        self._guard_owner(owner.user_public_id)
        bound_operator_public_id = self._resolve_operator_binding(owner, body)
        async with self._get_owner_lock(owner.user_public_id):
            return await self._create_delegate_locked(
                owner=owner,
                body=body,
                bound_operator_public_id=bound_operator_public_id,
            )

    async def _create_delegate_locked(
        self,
        *,
        owner: AuthPrincipal,
        body: DelegateCreateBody,
        bound_operator_public_id: str,
    ) -> DelegateCreatedPayload:
        """Execute the atomic create once the per-owner lock is held.

        Split out from :meth:`create_delegate` so the lock scope is
        obvious at the call site. The lock wraps the
        :meth:`_guard_proliferation` + insert + commit sequence so
        two concurrent same-owner calls in the same process cannot
        both pass the cap check.
        """
        async with self.repository.session() as session:
            await self._guard_proliferation(session, owner.user_public_id)
            now = datetime.now(UTC)
            identity = await self._create_delegate_identity(
                session,
                _DelegateIdentityCreateRequest(
                    owner=owner,
                    body=body,
                    bound_operator_public_id=bound_operator_public_id,
                    now=now,
                ),
            )
            pat = self.token_manager.create_delegate_access_token(
                identity.principal,
                issued_at=now,
                permissions=body.permissions,
            )
            session.add(
                UserActiveToken(
                    public_id=str(uuid.uuid7()),
                    user_public_id=identity.user_row.public_id,
                    jti=pat.jti,
                    token_hash=hash_token(pat.access_token),
                    token_type=TOKEN_TYPE_ACCESS,
                    issued_at=now,
                    expires_at=pat.expires_at,
                )
            )
            await session.commit()
        logger.info(
            "create_delegate: owner={} delegate={} username={}",
            owner.user_public_id,
            identity.user_row.public_id,
            identity.user_row.username,
        )
        return DelegateCreatedPayload(
            delegate=identity.delegate.model_copy(update={"token_expires_at": pat.expires_at}),
            access_token=pat.access_token,
            expires_in=pat.expires_in,
        )

    async def get_or_create_oauth_delegate(
        self, owner: AuthPrincipal, request: OAuthDelegateRequest
    ) -> OAuthDelegateIdentity:
        """Resolve one live binding with one outer commit and no legacy PAT.

        Args:
            owner: Authenticated owner whose token and live authority must both permit delegation.
            request: Exact client/resource/scope binding and explicit replacement policy.

        Returns:
            The dedicated delegate and grant after the outer commit succeeds.
        """
        self._validate_oauth_request(request)
        async with self.repository.session() as session:
            await self._begin_oauth_write(session)
            await OAuthTransaction(session).client(request.client_id, active_only=False)
            identity = await self.resolve_oauth_delegate_in_tx(session, owner, request)
            await session.commit()
            return identity

    async def _create_delegate_identity(
        self,
        session: AsyncSession,
        request: _DelegateIdentityCreateRequest,
    ) -> _DelegateIdentityBundle:
        """Insert user, caps, membership, and operational identity rows."""
        username = await self._reserve_unique_username(session, request.body.label)
        delegate_user = User(
            username=username,
            email=None,
            password_hash=self._mint_unusable_password_hash(),
            role=UserRole.AI_DELEGATE.value,
            is_active=True,
            created_at=request.now,
            created_by_user_public_id=request.owner.user_public_id,
            timestamp=request.now,
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence(_DELEGATES_TOPIC),
        )
        session.add(delegate_user)
        await session.flush()
        caps_row = UserTradingCaps(
            user_public_id=delegate_user.public_id,
            max_order_quantity_per_instrument=(request.body.caps.max_order_quantity_per_instrument),
            max_open_orders=request.body.caps.max_open_orders,
            max_daily_notional_usd=request.body.caps.max_daily_notional_usd,
            max_cancels_per_minute=request.body.caps.max_cancels_per_minute,
            timestamp=request.now,
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence(_DELEGATES_TOPIC),
        )
        session.add(caps_row)
        membership_row = UserOperatorMembership(
            user_public_id=delegate_user.public_id,
            operator_public_id=request.bound_operator_public_id,
            is_primary=True,
            timestamp=request.now,
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence(_DELEGATES_TOPIC),
        )
        session.add(membership_row)
        await session.flush()
        session.add(
            AiDelegate(
                public_id=str(uuid.uuid7()),
                user_public_id=delegate_user.public_id,
                last_seen_at=None,
                active_reviews_count=0,
                created_at=request.now,
                updated_at=request.now,
            )
        )
        principal = AuthPrincipal(
            username=delegate_user.username,
            role=UserRole.AI_DELEGATE,
            is_active=True,
            user_public_id=delegate_user.public_id,
            operator_public_ids=[request.bound_operator_public_id],
            operator_membership_public_ids={
                request.bound_operator_public_id: membership_row.public_id
            },
            primary_operator_public_id=request.bound_operator_public_id,
        )
        delegate = self._delegate_read_from_rows(
            user_row=delegate_user,
            caps_row=caps_row,
            label=self._label_from_username(delegate_user.username),
        )
        return _DelegateIdentityBundle(
            user_row=delegate_user,
            caps_row=caps_row,
            principal=principal,
            delegate=delegate,
        )

    async def get_oauth_delegate_by_grant(
        self, grant_public_id: str, client_id: str
    ) -> OAuthDelegateIdentity | None:
        """Project live authority and atomically retire all families of a dead binding.

        Args:
            grant_public_id: Exact OAuth grant identity.
            client_id: Exact registered client identity.

        Returns:
            The currently authorized delegate, or None for an invalid binding.
        """
        async with self.repository.session() as session:
            await self._begin_oauth_write(session)
            tx = OAuthTransaction(session)
            await tx.client(client_id, active_only=False)
            grant = await tx.grant(grant_public_id, client_id, lock=False)
            if grant is None:
                return None
            try:
                identity = await self.project_oauth_grant_in_tx(session, grant)
            except PermissionError:
                return None
            await session.commit()
            return identity

    @staticmethod
    async def _load_oauth_delegate(
        session: AsyncSession, *, owner_public_id: str, operator_public_id: str, client_id: str
    ) -> OAuthGrant | None:
        """Inspect the active binding only after the existing owner row is locked."""
        return (
            await session.execute(
                select(OAuthGrant)
                .where(
                    OAuthGrant.owner_user_public_id == owner_public_id,
                    OAuthGrant.operator_public_id == operator_public_id,
                    OAuthGrant.client_id == client_id,
                    OAuthGrant.revoked_at.is_(None),
                )
                .with_for_update()
                .execution_options(populate_existing=True)
            )
        ).scalar_one_or_none()

    async def _load_oauth_delegate_rows(
        self,
        session: AsyncSession,
        user_public_id: str,
        operator_public_id: str,
        owner_public_id: str,
    ) -> _DelegateIdentityBundle | None:
        """Project one active delegate's identity rows for OAuth reuse."""
        now = datetime.now(UTC)
        user_ts, user_known_to = where_active(User, now)
        caps_ts, caps_known_to = where_active(UserTradingCaps, now)
        membership_ts, membership_known_to = where_active(UserOperatorMembership, now)
        row = (
            await session.execute(
                select(User, UserTradingCaps, UserOperatorMembership)
                .join(AiDelegate, AiDelegate.user_public_id == User.public_id)
                .join(
                    UserTradingCaps,
                    and_(
                        UserTradingCaps.user_public_id == User.public_id,
                        caps_ts,
                        caps_known_to,
                    ),
                )
                .join(
                    UserOperatorMembership,
                    and_(
                        UserOperatorMembership.user_public_id == User.public_id,
                        UserOperatorMembership.operator_public_id == operator_public_id,
                        membership_ts,
                        membership_known_to,
                    ),
                )
                .where(
                    User.public_id == user_public_id,
                    User.role == UserRole.AI_DELEGATE.value,
                    User.created_by_user_public_id == owner_public_id,
                    User.is_active,
                    user_ts,
                    user_known_to,
                )
                .with_for_update()
                .execution_options(populate_existing=True)
            )
        ).first()
        if row is None:
            return None
        user_row, caps_row, membership_row = row
        if min(user_row.known_to, caps_row.known_to, membership_row.known_to) <= datetime.now(UTC):
            raise PermissionError("OAuth delegate authority changed during its lock wait")
        principal = AuthPrincipal(
            username=user_row.username,
            role=UserRole.AI_DELEGATE,
            is_active=True,
            user_public_id=user_row.public_id,
            operator_public_ids=[operator_public_id],
            operator_membership_public_ids={operator_public_id: membership_row.public_id},
            primary_operator_public_id=operator_public_id,
        )
        delegate = self._delegate_read_from_rows(
            user_row=user_row,
            caps_row=caps_row,
            label=self._label_from_username(user_row.username),
        )
        return _DelegateIdentityBundle(
            user_row=user_row,
            caps_row=caps_row,
            principal=principal,
            delegate=delegate,
        )

    def _resolve_operator_binding(
        self,
        owner: AuthPrincipal,
        body: DelegateCreateBody,
    ) -> str:
        """Pick + validate the operator the new delegate inherits.

         delegate created
        without a :class:`UserOperatorMembership` row has empty
        ``operator_public_ids`` on its minted JWT and is rejected
        by every MCP wallet-scope + operator-scope gate. The
        binding MUST land in the same transaction as the User +
        caps + token rows so a partial insert cannot leak a delegate
        that can authenticate but cannot act.
        Resolution order
            1. Caller whose named set carries ``IMPERSONATE_OPERATOR``
               plus an explicit ``operator_public_id`` → use it unchanged.
            2. Other caller + explicit ``operator_public_id``
               → MUST sit inside ``owner.operator_public_ids``
               otherwise raise :class:`DelegateOperatorBindingError`
               (cross-operator spoof attempt).
            3. No explicit pick → fall back to
               ``owner.primary_operator_public_id``. Empty primary
               + no explicit pick raises — the delegate would be
               ambiguously scoped.

        Args:
            owner: The creating principal. Its
                ``operator_public_ids`` set is the source of
                truth for what the caller may act AS.
            body: Parsed create body — ``body.operator_public_id``
                is the optional explicit selection.

        Returns:
            The validated operator UUID that will be written to
            the ``UserOperatorMembership`` row AND encoded into the
            delegate's minted JWT claims.

        Raises:
            DelegateOperatorBindingError: when the selection is
                outside the caller's claim set OR when no selection
                is provided and the caller has no primary operator.
        """
        explicit = body.operator_public_id
        if explicit is not None:
            if has_effective_permission(
                owner.role,
                owner.permissions,
                owner.permission_scope_version,
                Permission.IMPERSONATE_OPERATOR,
            ):
                return explicit
            if explicit not in owner.operator_public_ids:
                raise DelegateOperatorBindingError(
                    f"Operator '{explicit}' is not in the caller's authenticated set."
                )
            return explicit
        if not owner.primary_operator_public_id:
            raise DelegateOperatorBindingError(
                "Caller has no primary operator — supply `operator_public_id` explicitly."
            )
        return owner.primary_operator_public_id

    @staticmethod
    def _global_delegate_read_query() -> Select[User, UserTradingCaps]:
        """Select active delegate projections without creator or membership filtering.

        Only the explicitly global read methods use this query. Mutation loaders
        retain their separate creator-owned predicates.
        """
        now = _now_for_join()
        caps_ts, caps_known_to = where_active(UserTradingCaps, now)
        user_ts, user_known_to = where_active(User, now)
        return (
            select(User, UserTradingCaps)
            .join(
                UserTradingCaps,
                (UserTradingCaps.user_public_id == User.public_id) & caps_ts & caps_known_to,
                isouter=True,
            )
            .where(
                User.role.in_(tuple(sorted(AI_REVIEW_PRINCIPAL_ROLES))),
                User.is_active,
                user_ts,
                user_known_to,
            )
        )

    async def list_all_delegates(self) -> list[DelegateRead]:
        """Read every active delegate, including delegates without desk memberships.

        The caller must enforce global read authority before choosing this method.
        No credentials are returned and no delegate lifecycle action is performed.

        Returns:
            Active delegate metadata and caps across all creators and desks.
        """
        async with self.repository.session() as session:
            rows = (await session.execute(self._global_delegate_read_query())).all()
            return await self._with_token_expiry(
                session,
                [
                    self._delegate_read_from_rows(
                        user_row=user,
                        caps_row=caps,
                        label=self._label_from_username(user.username),
                    )
                    for user, caps in rows
                ],
            )

    async def get_any_delegate(self, public_id: str) -> DelegateRead:
        """Read one active delegate under externally enforced global read authority.

        This query deliberately does not share the owner-checked mutation loader.
        Missing and inactive delegates raise ``DelegateNotFoundError``.

        Args:
            public_id: Stable identifier of the delegate to observe.

        Returns:
            Active delegate metadata and caps without credentials.

        Raises:
            DelegateNotFoundError: When no active delegate has this identifier.
        """
        async with self.repository.session() as session:
            statement = self._global_delegate_read_query().where(User.public_id == public_id)
            row = (await session.execute(statement)).first()
            if row is None:
                raise DelegateNotFoundError(public_id)
            (delegate,) = await self._with_token_expiry(
                session,
                [
                    self._delegate_read_from_rows(
                        user_row=row[0],
                        caps_row=row[1],
                        label=self._label_from_username(row[0].username),
                    )
                ],
            )
            return delegate

    async def list_delegates(
        self,
        owner_public_id: str | None = None,
        *,
        operator_public_ids: list[str] | None = None,
    ) -> list[DelegateRead]:
        """Return every active delegate visible through one read scope.

        Management callers retain the historical creator-owner view.
        Read-only callers use operator memberships, matching wallet scope.
        Exactly one scope must be supplied. An empty operator scope returns
        an empty list without querying.
        Excludes deactivated delegates (``is_active=False``) so
        the frontend list view matches the
        ``POST /deactivate`` semantic — a deactivated delegate
        drops out of the list view + detail view reports 404.

        Args:
            owner_public_id: Creator UUID for the historical management view.
            operator_public_ids: Operator memberships for the read-only view.

        Returns:
            List of :class:`DelegateRead` projections in the selected scope.
        """
        if (owner_public_id is None) == (operator_public_ids is None):
            raise InvalidOwnerPrincipalError("Exactly one AI delegate read scope must be supplied.")
        if owner_public_id is not None:
            self._guard_owner(owner_public_id)
        elif not operator_public_ids:
            return []
        async with self.repository.session() as session:
            now = _now_for_join()
            caps_ts, caps_known_to = where_active(UserTradingCaps, now)
            user_ts, user_known_to = where_active(User, now)
            stmt = select(User, UserTradingCaps).join(
                UserTradingCaps,
                (UserTradingCaps.user_public_id == User.public_id) & caps_ts & caps_known_to,
                isouter=True,
            )
            if owner_public_id is not None:
                stmt = stmt.where(User.created_by_user_public_id == owner_public_id)
            else:
                membership_ts, membership_known_to = where_active(UserOperatorMembership, now)
                stmt = stmt.join(
                    UserOperatorMembership,
                    (UserOperatorMembership.user_public_id == User.public_id)
                    & membership_ts
                    & membership_known_to,
                ).where(UserOperatorMembership.operator_public_id.in_(operator_public_ids or []))
            stmt = stmt.where(
                User.role.in_(tuple(sorted(AI_REVIEW_PRINCIPAL_ROLES))),
                User.is_active,
                user_ts,
                user_known_to,
            )
            rows = (await session.execute(stmt)).all()
            delegates: list[DelegateRead] = []
            seen_user_public_ids: set[str] = set()
            for user_row, caps_row in rows:
                if user_row.public_id in seen_user_public_ids:
                    continue
                seen_user_public_ids.add(user_row.public_id)
                delegates.append(
                    self._delegate_read_from_rows(
                        user_row=user_row,
                        caps_row=caps_row,
                        label=self._label_from_username(user_row.username),
                    )
                )
            return await self._with_token_expiry(session, delegates)

    async def get_delegate(
        self,
        public_id: str,
        owner_public_id: str | None = None,
        *,
        operator_public_ids: list[str] | None = None,
    ) -> DelegateRead:
        """Fetch one active delegate in a creator or membership scope.

        Raises :class:`DelegateNotFoundError` rather than returning
        ``None`` so the route handler can map cleanly to a 404.
        Management callers retain creator ownership. Read-only callers
        may read delegates bound to one of their operators.

        Args:
            public_id: UUID of the delegate to fetch.
            owner_public_id: Creator UUID for the management view.
            operator_public_ids: Operator memberships for read-only access.

        Returns:
            :class:`DelegateRead` projection of the active
            delegate + its caps.

        Raises:
            InvalidOwnerPrincipalError: if ``owner_public_id`` is
                empty.
        """
        if (owner_public_id is None) == (operator_public_ids is None):
            raise InvalidOwnerPrincipalError("Exactly one AI delegate read scope must be supplied.")
        async with self.repository.session() as session:
            if owner_public_id is not None:
                self._guard_owner(owner_public_id)
                user_row, caps_row = await self._load_delegate_with_caps(
                    session, public_id, owner_public_id
                )
            else:
                if not operator_public_ids:
                    raise DelegateNotFoundError(public_id)
                user_row, caps_row = await self._load_delegate_for_operators(
                    session,
                    public_id,
                    operator_public_ids,
                )
            (delegate,) = await self._with_token_expiry(
                session,
                [
                    self._delegate_read_from_rows(
                        user_row=user_row,
                        caps_row=caps_row,
                        label=self._label_from_username(user_row.username),
                    )
                ],
            )
        return delegate

    async def update_caps(
        self,
        public_id: str,
        owner_public_id: str,
        body: DelegateCapsUpdateBody,
    ) -> DelegateRead:
        """SCD2 close+insert new caps for a delegate the caller owns.

        Closes the current ``user_trading_caps`` row and inserts a
        fresh one carrying ``body.caps``. Cap history is fully
        auditable via SCD2 point-in-time queries.
        Raises :class:`DelegateNotFoundError` when the delegate
        either doesn't exist or is owned by a different operator.

        Args:
            public_id: UUID of the delegate whose caps should
                update.
            owner_public_id: Calling operator's UUID; enforces
                ownership via the DB WHERE clause.
            body: Replacement :class:`DelegateCapsUpdateBody`.
                Every field replaces the corresponding cap; a
                ``None`` field means "unbounded" on that axis.

        Returns:
            :class:`DelegateRead` projection after the new caps
            row has committed.

        Raises:
            InvalidOwnerPrincipalError: if ``owner_public_id`` is
                empty.
        """
        self._guard_owner(owner_public_id)
        async with self.repository.session() as session:
            await begin_scd2_write(session)
            user_row, _caps = await self._load_delegate_with_caps(
                session, public_id, owner_public_id
            )
            now = datetime.now(UTC)
            new_values: dict[str, object] = {
                "user_public_id": user_row.public_id,
                "max_order_quantity_per_instrument": body.caps.max_order_quantity_per_instrument,
                "max_open_orders": body.caps.max_open_orders,
                "max_daily_notional_usd": body.caps.max_daily_notional_usd,
                "max_cancels_per_minute": body.caps.max_cancels_per_minute,
                "session_id": self._tracker.session_id,
                "sequence_id": self._tracker.next_sequence(_DELEGATES_TOPIC),
            }
            refreshed = await close_and_insert(
                session=session,
                model=UserTradingCaps,
                match_filters=[UserTradingCaps.user_public_id == user_row.public_id],
                new_values=new_values,
                bus_time=now,
            )
            await session.commit()
            (delegate,) = await self._with_token_expiry(
                session,
                [
                    self._delegate_read_from_rows(
                        user_row=user_row,
                        caps_row=refreshed,
                        label=self._label_from_username(user_row.username),
                    )
                ],
            )
        return delegate

    @staticmethod
    async def _guard_proliferation(session: AsyncSession, owner_public_id: str) -> None:
        """Enforce the configured limit on live delegates per operator.

         Bounds the blast radius of a leaked
        operator session. Counts ONLY active (``is_active=True``)
        open-ended delegate Users; deactivated rows don't count
        so rotations remain unbounded. Fails-closed with
        :class:`DelegateProliferationError` so the route can map
        to 409 before the atomic create transaction opens.
        The count
        + insert pair runs under PostgreSQL's default READ
        COMMITTED isolation, which does NOT serialise two
        concurrent ``POST /api/ai-delegates`` calls from the same
        owner — both could read count=4, both pass the guard, and
        both commit (minting 6 delegates through a 5-delegate cap).
        Since the cap is the blast-radius control for a leaked
        operator session, serialisation is a security invariant
        not just a data-integrity nit.
        Closure: lock the owning User row with
        ``SELECT... FOR UPDATE`` BEFORE counting. On PostgreSQL
        this blocks any concurrent transaction that would also lock
        the same owner row until this commit completes; on SQLite
        the write lock already serialises transactions so the
        clause is a no-op. Either way, the count → guard → insert
        sequence becomes atomic per-owner.

        Args:
            session: Active :class:`AsyncSession` from the calling
                transaction.
            owner_public_id: UUID of the creating operator.
        """
        now = _now_for_join()
        user_ts, user_known_to = where_active(User, now)
        lock_stmt = (
            select(User.public_id)
            .where(
                User.public_id == owner_public_id,
                user_ts,
                user_known_to,
            )
            .with_for_update()
        )
        await session.execute(lock_stmt)
        count_stmt = (
            select(func.count())
            .select_from(User)
            .where(
                User.created_by_user_public_id == owner_public_id,
                User.role.in_(tuple(sorted(AI_REVIEW_PRINCIPAL_ROLES))),
                User.is_active,
                User.known_to > now,
            )
        )
        current_count = (await session.execute(count_stmt)).scalar_one()
        limit = await load_ai_principal_limit(session, DELEGATE_LIMIT)
        if current_count >= limit:
            raise DelegateProliferationError(
                f"Operator {owner_public_id} already owns {current_count} active "
                f"AI delegates (limit {limit}). Deactivate an "
                "existing delegate before creating a new one."
            )

    @staticmethod
    def _guard_owner(owner_public_id: str) -> None:
        """Reject empty ``owner_public_id`` so ownerless rows can't appear.

        A legacy/misconfigured token
        could decode with ``user_public_id=""``. Allowing that
        through would persist ``created_by_user_public_id=""`` on
        new delegates, visible to every other blank-ID operator
        principal. Fail closed with
        :class:`InvalidOwnerPrincipalError` so the route layer
        raises 401 instead of silently creating orphan rows.
        """
        if not owner_public_id:
            raise InvalidOwnerPrincipalError(
                "AI delegate management requires a populated user_public_id "
                "on the caller's principal."
            )

    async def _reserve_unique_username(self, session: AsyncSession, label: str) -> str:
        """Derive a unique ``ai-<slug>-<suffix>`` username from the label.

        Probes up to 8 candidate usernames — each collision appends
        a fresh 6-char suffix. The practical collision rate is
        effectively zero under normal load; the bound exists to
        surface pathological inputs loudly rather than spin
        forever.
        """
        slug = self._slugify_label(label)
        for _attempt in range(8):
            candidate = f"ai-{slug}-{self._random_suffix()}"
            stmt = select(User).where(User.username == candidate, *where_active_now(User))
            existing = (await session.execute(stmt)).scalar_one_or_none()
            if existing is None:
                return candidate
        raise DelegateLabelConflictError(
            f"Could not derive a unique username from label '{label}' after 8 attempts"
        )

    async def _load_delegate_with_caps(
        self,
        session: AsyncSession,
        public_id: str,
        owner_public_id: str,
    ) -> tuple[User, UserTradingCaps | None]:
        """Load the SCD2-active delegate User + caps pair for a specific owner.

        Joins ``user_trading_caps`` so the caller gets the caps
        row in one round-trip. The owner guard is enforced at the
        SQL level so a leaked public_id from a different tenant
        still surfaces as ``DelegateNotFoundError``.
        """
        now = _now_for_join()
        caps_ts, caps_known_to = where_active(UserTradingCaps, now)
        user_ts, user_known_to = where_active(User, now)
        stmt = (
            select(User, UserTradingCaps)
            .join(
                UserTradingCaps,
                (UserTradingCaps.user_public_id == User.public_id) & caps_ts & caps_known_to,
                isouter=True,
            )
            .where(
                User.public_id == public_id,
                User.created_by_user_public_id == owner_public_id,
                User.role.in_(tuple(sorted(AI_REVIEW_PRINCIPAL_ROLES))),
                User.is_active,
                user_ts,
                user_known_to,
            )
        )
        row = (await session.execute(stmt)).first()
        if row is None:
            raise DelegateNotFoundError(public_id)
        return row[0], row[1]

    async def _load_delegate_for_operators(
        self,
        session: AsyncSession,
        public_id: str,
        operator_public_ids: list[str],
    ) -> tuple[User, UserTradingCaps | None]:
        """Load one active delegate reachable through operator membership.

        Args:
            session: Active database session.
            public_id: Delegate user identifier.
            operator_public_ids: Caller operator memberships.

        Returns:
            Active delegate user and optional caps row.

        Raises:
            DelegateNotFoundError: If the delegate is absent or outside scope.
        """
        now = _now_for_join()
        caps_ts, caps_known_to = where_active(UserTradingCaps, now)
        user_ts, user_known_to = where_active(User, now)
        membership_ts, membership_known_to = where_active(UserOperatorMembership, now)
        stmt = (
            select(User, UserTradingCaps)
            .join(
                UserTradingCaps,
                (UserTradingCaps.user_public_id == User.public_id) & caps_ts & caps_known_to,
                isouter=True,
            )
            .join(
                UserOperatorMembership,
                (UserOperatorMembership.user_public_id == User.public_id)
                & membership_ts
                & membership_known_to,
            )
            .where(
                User.public_id == public_id,
                UserOperatorMembership.operator_public_id.in_(operator_public_ids),
                User.role.in_(tuple(sorted(AI_REVIEW_PRINCIPAL_ROLES))),
                User.is_active,
                user_ts,
                user_known_to,
            )
        )
        row = (await session.execute(stmt)).first()
        if row is None:
            raise DelegateNotFoundError(public_id)
        return row[0], row[1]

    @staticmethod
    async def _with_token_expiry(
        session: AsyncSession, delegates: list[DelegateRead]
    ) -> list[DelegateRead]:
        """Attach each delegate's latest live access-token expiry.

        Delegate access tokens expire after a fixed lifetime, and an expired
        token silently disconnects the delegate's MCP client (#520). The
        expiry shown is the latest ``expires_at`` among the delegate user's
        unrevoked access tokens, so a rotated token supersedes the old one.
        A delegate without one (all revoked, or none recorded) gets None.
        One grouped query covers the whole list.

        Args:
            session: Open session of the calling read.
            delegates: Delegate projections to enrich.

        Returns:
            The projections, in order, with ``token_expires_at`` set.
        """
        if not delegates:
            return delegates
        rows = await session.execute(
            select(UserActiveToken.user_public_id, func.max(UserActiveToken.expires_at))
            .where(
                UserActiveToken.user_public_id.in_([d.public_id for d in delegates]),
                UserActiveToken.token_type == TOKEN_TYPE_ACCESS,
                UserActiveToken.revoked_at.is_(None),
            )
            .group_by(UserActiveToken.user_public_id)
        )
        expiry: dict[str, datetime] = dict(rows.all())
        return [
            delegate.model_copy(update={"token_expires_at": expiry.get(delegate.public_id)})
            for delegate in delegates
        ]

    def _delegate_read_from_rows(
        self,
        *,
        user_row: User,
        caps_row: UserTradingCaps | None,
        label: str,
    ) -> DelegateRead:
        """Project the User + caps ORM rows into the API schema."""
        caps_body = DelegateCapsBody(
            max_order_quantity_per_instrument=self._coerce_caps_json(caps_row),
            max_open_orders=caps_row.max_open_orders if caps_row else None,
            max_daily_notional_usd=(
                float(caps_row.max_daily_notional_usd)
                if caps_row and caps_row.max_daily_notional_usd is not None
                else None
            ),
            max_cancels_per_minute=(caps_row.max_cancels_per_minute if caps_row else None),
        )
        return DelegateRead(
            public_id=user_row.public_id,
            username=user_row.username,
            label=label,
            created_by_user_public_id=user_row.created_by_user_public_id or "",
            created_at=user_row.created_at,
            is_active=user_row.is_active,
            caps=caps_body,
        )

    @staticmethod
    def _coerce_caps_json(caps_row: UserTradingCaps | None) -> JsonObject | None:
        """Pass through the JSON dict; None when no caps row or column is NULL."""
        if caps_row is None:
            return None
        value = caps_row.max_order_quantity_per_instrument
        if value is None:
            return None
        return value

    @staticmethod
    def _slugify_label(label: str) -> str:
        """Lowercase + strip-nonalnum slug used as the username infix."""
        cleaned = "".join(c for c in label.lower() if c.isalnum() or c == "-")
        cleaned = cleaned.strip("-")
        return cleaned or "delegate"

    @staticmethod
    def _random_suffix() -> str:
        """6-char url-safe suffix for username uniqueness."""
        return secrets.token_urlsafe(6).replace("_", "").replace("-", "")[:6].lower()

    @staticmethod
    def _label_from_username(username: str) -> str:
        """Recover the human-readable label from the ``ai-<label>-<suffix>`` username."""
        if not username.startswith("ai-"):
            return username
        stripped = username[3:]
        parts = stripped.rsplit("-", 1)
        if len(parts) == 2 and parts[0]:
            return parts[0]
        return stripped

    @staticmethod
    def _mint_unusable_password_hash() -> str:
        """Generate a bcrypt hash from a random secret.

        AI delegates never authenticate via password — they use
        the access/refresh JWT pair returned from create. But the
        ``User`` model requires a non-null ``password_hash``, so
        we hash a fresh random token the operator never sees. Any
        attacker who somehow triggers the login path with a
        delegate's username will face a password they can't
        recover from the hash.
        """
        random_secret = secrets.token_urlsafe(32).encode("utf-8")
        return bcrypt.hashpw(random_secret, bcrypt.gensalt()).decode("utf-8")

    @staticmethod
    async def _begin_oauth_write(session: AsyncSession) -> None:
        """Select isolation before reads; helpers never own transaction boundaries."""
        dialect = session.get_bind().dialect.name
        statement = (
            "BEGIN IMMEDIATE"
            if dialect == "sqlite"
            else "SET TRANSACTION ISOLATION LEVEL READ COMMITTED"
        )
        await session.execute(text(statement))

    @staticmethod
    def _validate_oauth_request(request: OAuthDelegateRequest) -> None:
        """Validate identity and the request's scope ceiling before inserting rows."""
        if not request.client_id.strip() or not request.resource.strip():
            raise ValueError("OAuth delegate client and resource must be non-empty")
        validate_oauth_scopes(request.scopes, scope_ceiling=request.scope_ceiling)

    async def resolve_oauth_delegate_in_tx(
        self, session: AsyncSession, owner: AuthPrincipal, request: OAuthDelegateRequest
    ) -> OAuthDelegateIdentity:
        """Resolve authority and binding without a nested session, commit, or PAT.

        Args:
            session: Caller-owned transaction with isolation selected before decision reads.
            owner: Authenticated owner whose token and live authority must both permit delegation.
            request: Exact client/resource/scope binding and explicit replacement policy.

        Returns:
            The exact live or newly created binding, pending the caller commit.
        """
        self._guard_owner(owner.user_public_id)
        self._validate_oauth_request(request)
        current = await lock_oauth_owner(
            session, owner, permissions_for_oauth_scopes(request.scopes)
        )
        operator = await lock_oauth_operator(session, current, request.operator_public_id)
        grant = await self._load_oauth_delegate(
            session,
            owner_public_id=current.user_public_id,
            operator_public_id=operator,
            client_id=request.client_id,
        )
        identity = await self._reuse_oauth_binding(session, grant, request)
        if identity is None:
            await self._guard_proliferation(session, current.user_public_id)
            identity = await self._create_delegate_identity(
                session,
                _DelegateIdentityCreateRequest(
                    owner=current,
                    body=DelegateCreateBody(
                        label=request.label, caps=DelegateCapsBody(), operator_public_id=operator
                    ),
                    bound_operator_public_id=operator,
                    now=datetime.now(UTC),
                ),
            )
        elif grant is not None and grant.revoked_at is None:
            return OAuthDelegateIdentity(identity.delegate, identity.principal, grant.public_id)
        new_grant = OAuthGrant(
            public_id=str(uuid.uuid7()),
            owner_user_public_id=current.user_public_id,
            delegate_user_public_id=identity.user_row.public_id,
            client_id=request.client_id,
            resource=request.resource,
            scopes=list(dict.fromkeys(request.scopes)),
            operator_public_id=operator,
            created_at=datetime.now(UTC),
        )
        session.add(new_grant)
        await session.flush()
        return OAuthDelegateIdentity(identity.delegate, identity.principal, new_grant.public_id)

    async def _reuse_oauth_binding(
        self, session: AsyncSession, grant: OAuthGrant | None, request: OAuthDelegateRequest
    ) -> _DelegateIdentityBundle | None:
        """Reuse exact live bindings or explicitly retire the old grant and all families."""
        if grant is None:
            return None
        exact = grant.resource == request.resource and set(grant.scopes) == set(request.scopes)
        if not exact and not request.replace_existing_grant:
            raise OAuthGrantReplacementRequiredError("OAuth binding requires explicit replacement")
        identity = await self._load_oauth_delegate_rows(
            session,
            grant.delegate_user_public_id,
            grant.operator_public_id,
            grant.owner_user_public_id,
        )
        if identity is None or not exact:
            await OAuthTransaction(session).revoke_grant(grant.public_id, datetime.now(UTC))
            await session.flush()
        return identity

    async def project_oauth_grant_in_tx(
        self, session: AsyncSession, grant: OAuthGrant
    ) -> OAuthDelegateIdentity | None:
        """Check current owner, operator, delegate role and creator in the caller's transaction.

        Args:
            session: Caller-owned transaction with isolation selected before decision reads.
            grant: Persisted grant whose complete current authority linkage must be revalidated.

        Returns:
            The live delegate, or None after retiring a dead delegate binding.
        """
        owner_row = (
            await session.execute(
                select(User).where(
                    User.public_id == grant.owner_user_public_id,
                    *where_active_now(User),
                )
            )
        ).scalar_one_or_none()
        if owner_row is None:
            raise PermissionError("OAuth grant owner is no longer current")
        try:
            owner_role = UserRole(owner_row.role)
        except ValueError as error:
            raise PermissionError("OAuth owner role is not recognized") from error
        owner = AuthPrincipal(
            username=owner_row.username,
            role=owner_role,
            user_public_id=owner_row.public_id,
            is_active=owner_row.is_active,
            operator_public_ids=[grant.operator_public_id],
            primary_operator_public_id=grant.operator_public_id,
        )
        current = await lock_oauth_owner(session, owner, permissions_for_oauth_scopes(grant.scopes))
        await lock_oauth_operator(session, current, grant.operator_public_id)
        locked = await OAuthTransaction(session).grant(grant.public_id, grant.client_id)
        if locked is None:
            return None
        identity = await self._load_oauth_delegate_rows(
            session,
            locked.delegate_user_public_id,
            locked.operator_public_id,
            locked.owner_user_public_id,
        )
        if identity is None:
            await OAuthTransaction(session).revoke_grant(locked.public_id, datetime.now(UTC))
            return None
        return OAuthDelegateIdentity(
            identity.delegate,
            identity.principal,
            locked.public_id,
            owner_can_read_account=has_effective_permission(
                current.role,
                current.permissions,
                current.permission_scope_version,
                Permission.READ_ACCOUNT_STATE,
            ),
        )


_uuid7 = uuid7
