"""Authentication routes module.

This module provides FastAPI routes for user authentication
including login, logout, token refresh, and user management.
"""

from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from typing import Annotated
from typing import Literal
from uuid import uuid7

from fastapi import APIRouter
from fastapi import Depends
from fastapi import HTTPException
from fastapi import Query
from fastapi import Request
from fastapi import Response
from fastapi import status
from loguru import logger

from snapper.api.auth.schemas.ws_token import WsAuthorizationContext
from snapper.api.auth.services.ws_token_service import get_ws_token_service
from snapper.api.schemas.base import MessageResponse
from snapper.auth.client_compatibility import client_response_role
from snapper.auth.client_compatibility import session_response_profile
from snapper.auth.client_compatibility import set_session_response_headers
from snapper.auth.dependencies import get_csrf_manager
from snapper.auth.dependencies import require_any_permission
from snapper.auth.dependencies import require_authentication
from snapper.auth.dependencies import require_permission
from snapper.auth.dependencies import validate_csrf_token
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.permissions import get_effective_permissions
from snapper.auth.domain.permissions import get_session_permissions
from snapper.auth.domain.permissions import has_global_read_permission
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.auth.schemas.requests import AdminResetPasswordRequest
from snapper.auth.schemas.requests import ChangePasswordRequest
from snapper.auth.schemas.requests import CreateUserRequest
from snapper.auth.schemas.requests import DeactivateUserRequest
from snapper.auth.schemas.requests import LoginRequest
from snapper.auth.schemas.requests import RefreshTokenPayload
from snapper.auth.schemas.requests import RefreshTokenRequest
from snapper.auth.schemas.requests import UpdateAuthMeRequest
from snapper.auth.schemas.requests import UpdateUserRequest
from snapper.auth.schemas.responses import LoginData
from snapper.auth.schemas.responses import LoginResponse
from snapper.auth.schemas.responses import RefreshData
from snapper.auth.schemas.responses import RefreshResponse
from snapper.auth.schemas.responses import UserDirectoryResponse
from snapper.auth.schemas.responses import UserListResponse
from snapper.auth.schemas.responses import UserResponse
from snapper.auth.schemas.responses import WsTokenData
from snapper.auth.schemas.responses import WsTokenResponse
from snapper.auth.schemas.tokens import TokenClaims
from snapper.auth.schemas.tokens import TokenPair
from snapper.auth.schemas.user import UserProfile
from snapper.auth.tokens import PERMISSION_SCOPE_VERSION
from snapper.auth.tokens import REFRESH_JTI_PREFIX
from snapper.auth.tokens import TOKEN_TYPE_REFRESH
from snapper.auth.tokens import PermissionScopeError
from snapper.auth.tokens import TokenManager
from snapper.auth.tokens import get_token_manager
from snapper.auth.user_service import DeskMembershipAuthorizationError
from snapper.auth.user_service import UserAuthorityConflictError
from snapper.auth.user_service import get_user_service
from snapper.data.repository import DeskMembershipNotFoundError
from snapper.data.repository import DeskMembershipTargetError
from snapper.data.repository import Repository
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.server.dependencies import get_repository_dependency
from snapper.server.json_body import json_body
from snapper.server.json_body import openapi_schema
from snapper.server.json_body import optional_json_body
from snapper.server.rate_limiting import ACCOUNT_CHANGE_RATE_LIMIT
from snapper.server.rate_limiting import ACCOUNT_RESET_RATE_LIMIT
from snapper.server.rate_limiting import WS_TOKEN_RATE_LIMIT
from snapper.server.rate_limiting import clear_failed_login_attempts
from snapper.server.rate_limiting import enforce_failed_login_rate_limit
from snapper.server.rate_limiting import limiter
from snapper.server.rate_limiting import register_failed_login_attempt

_AUTH_API_PATH = "/api/auth"
_REST_STREAM = "rest.control"
_USER_NOT_FOUND = "User not found"
_SESSION_AUTHORITY_CHANGED = "Session authority changed; sign in again"


@dataclass(frozen=True)
class _RefreshIdentity:
    """Verified refresh claims and their current account identity."""

    token_manager: TokenManager
    claims: TokenClaims
    user: UserProfile
    principal: AuthPrincipal


@dataclass(frozen=True)
class _RefreshRotation:
    """Winning token rotation and the capabilities it carries."""

    token_pair: TokenPair
    principal: AuthPrincipal
    permission_values: list[str] | None
    permission_scope_version: int | None


def _mint_provenance(request: Request) -> tuple[str, int, str, datetime]:
    """Extract one sid/seq/pid/ts quad from the REST tracker.

    Called once per handler. All nested minted DTOs in the response
    tree share the same provenance quad.

    Args:
        request: FastAPI request with app.state.rest_tracker.

    Returns:
        Tuple of (session_id, sequence_id, public_id, timestamp).
    """
    tracker: SequenceTracker = request.app.state.rest_tracker
    return tracker.session_id, tracker.next_sequence(_REST_STREAM), str(uuid7()), datetime.now(UTC)


def _should_return_tokens(request: Request) -> bool:
    """Return ``True`` when the caller opted into body-embedded tokens.

    MCP / CLI clients have no cookie jar; they pass
    ``?return_tokens=true`` on ``/api/auth/login`` or
    ``/api/auth/refresh`` to receive the access + refresh JWTs in the
    response body for subsequent ``Authorization: Bearer`` calls. The
    browser flow omits the query param and gets cookie-only behavior
    (unchanged).

    Args:
        request: FastAPI request whose ``query_params`` are consulted.

    Returns:
        ``True`` if ``?return_tokens=true`` (case-insensitive)
        ``False`` otherwise — including the canonical absent-param
        default, which preserves the cookie-only browser flow.
    """
    value = request.query_params.get("return_tokens", "").strip().lower()
    return value == "true"


def _authenticated_session_profile(
    user: UserProfile,
    principal: AuthPrincipal,
    token_permissions: list[str] | None,
    permission_scope_version: int | None,
) -> UserProfile:
    """Project current-session capabilities and state onto a user profile.

    Args:
        user: Account profile being returned.
        principal: Authenticated principal supplying wallet and delegate state.
        token_permissions: Permission strings carried by the current token.
        permission_scope_version: Version governing token-scope compatibility.

    Returns:
        Profile enriched with current token capabilities and session state.
    """
    effective_permissions = sorted(
        get_effective_permissions(
            principal.role,
            token_permissions,
            permission_scope_version,
        ),
        key=lambda permission: permission.value,
    )
    return user.model_copy(
        update={
            "active_wallet_public_id": principal.active_wallet_public_id,
            "effective_permissions": effective_permissions,
            "delegate_public_id": principal.delegate_public_id,
        }
    )


def _extract_refresh_bearer_token(request: Request) -> str | None:
    """Pull a refresh JWT from the ``Authorization: Bearer`` header.

    ``POST /api/auth/refresh`` reads the bearer header
    FIRST and falls back to the ``refresh_token`` cookie. MCP clients
    without cookie jars exclusively use the header path; browser
    clients continue to hit the cookie path untouched.

    Args:
        request: FastAPI request whose ``Authorization`` header is
            inspected.

    Returns:
        The token string if a ``Bearer`` header is present, else
        ``None``. The returned value is NOT verified — callers still
        run it through :meth:`TokenManager.verify_token` per the
        existing refresh flow.
    """
    auth_header = request.headers.get("authorization")
    if not auth_header:
        return None
    parts = auth_header.split(None, 1)
    if len(parts) != 2 or parts[0].lower() != "bearer":
        return None
    token = parts[1].strip()
    return token or None


def _message_response(request: Request, message: str) -> MessageResponse:
    """Create a stamped MessageResponse with provenance from the REST tracker.

    Args:
        request: FastAPI request (provides access to app.state.rest_tracker).
        message: Response message string.

    Returns:
        MessageResponse with session_id and sequence_id from the REST tracker.
    """
    sid, seq, pid, ts = _mint_provenance(request)
    return MessageResponse(
        payload=message,
        session_id=sid,
        sequence_id=seq,
        public_id=pid,
        timestamp=ts,
    )


router = APIRouter(prefix="/auth", tags=["authentication"])


@router.post("/login", openapi_extra=openapi_schema(LoginRequest))
async def login(
    request: Request,
    response: Response,
    login_data: Annotated[LoginRequest, Depends(json_body(LoginRequest))],
    repo: Annotated[Repository, Depends(get_repository_dependency)],
) -> LoginResponse:
    """Authenticate user and create session.

    Sets access_token, refresh_token, and csrf_token cookies.
    When the caller passes ``?return_tokens=true``
    the access / refresh JWTs are ALSO embedded in the response body
    so MCP / CLI clients with no cookie jar can store them for
    subsequent ``Authorization: Bearer`` calls. Cookies are still
    set unconditionally for the browser flow.

    Args:
        request: FastAPI request.
        response: FastAPI response for setting cookies.
        login_data: Login credentials.
        repo: Repository used to persist the freshly-minted token
            pair in ``user_active_tokens`` so the
             DB-backed ``verify_token`` and the kill switch
            can see the rows on the next request.

    Returns:
        LoginResponse with user profile.

    Raises:
        HTTPException: 401 if credentials invalid.
    """
    enforce_failed_login_rate_limit(request, login_data.payload.username)
    user_service = get_user_service()
    settings = request.app.state.settings
    user = await user_service.authenticate_user(
        login_data.payload.username, login_data.payload.password
    )
    if not user:
        register_failed_login_attempt(request, login_data.payload.username)
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid username or password",
        )
    clear_failed_login_attempts(request, login_data.payload.username)
    token_manager = get_token_manager()
    principal = await user_service.build_auth_principal(user)
    try:
        token_pair = token_manager.create_tokens(
            principal,
            permissions=login_data.payload.permissions,
        )
    except PermissionScopeError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=str(exc),
        ) from exc
    await token_manager.persist_tokens(token_pair, principal.user_public_id, repo)
    csrf_manager = get_csrf_manager()
    csrf_token = csrf_manager.generate_token()
    cookie_secure = settings.session_secure
    cookie_samesite: Literal["lax", "strict"] = (
        "lax" if settings.session_same_site == "lax" else "strict"
    )
    response.set_cookie(
        key="refresh_token",
        value=token_pair.refresh_token,
        httponly=True,
        secure=cookie_secure,
        samesite=cookie_samesite,
        path=_AUTH_API_PATH,
        max_age=7 * 24 * 60 * 60,
    )
    response.set_cookie(
        key="access_token",
        value=token_pair.access_token,
        httponly=True,
        secure=cookie_secure,
        samesite=cookie_samesite,
    )
    response.set_cookie(
        key="csrf_token",
        value=csrf_token,
        httponly=False,
        secure=cookie_secure,
        samesite=cookie_samesite,
        path="/",
    )
    sid, seq, _pid, ts = _mint_provenance(request)
    requested_permissions = login_data.payload.permissions
    token_permissions = (
        None
        if requested_permissions is None
        else [permission.value for permission in requested_permissions]
    )
    user = _authenticated_session_profile(
        user,
        principal,
        token_permissions,
        PERMISSION_SCOPE_VERSION,
    )
    user = session_response_profile(request, response, user)
    return_tokens = _should_return_tokens(request)
    login_payload = LoginData(
        session_id=sid,
        sequence_id=seq,
        public_id=str(uuid7()),
        timestamp=ts,
        message="Login successful",
        expires_in=15 * 60,
        user=user,
        access_token=token_pair.access_token if return_tokens else None,
        refresh_token=token_pair.refresh_token if return_tokens else None,
    )
    return LoginResponse(
        payload=login_payload,
        session_id=sid,
        sequence_id=seq,
        public_id=str(uuid7()),
        timestamp=ts,
    )


async def _readable_wallet_ids(principal: AuthPrincipal, repo: Repository) -> set[str]:
    """Return the wallet ids this principal may SEE right now.

    Shared by the two paths through :func:`_apply_wallet_hint` — the
    hint being validated and the carried claim being re-validated — so
    the two can never drift onto different planes. A named set carrying
    global read authority sees every active wallet; every other set
    sees the READ plane (operator scope grants UNION the user's personal
    ``wallet_user_read_grants`` rows).

    Args:
        principal: Authenticated caller whose visibility is resolved.
        repo: Repository for the wallet lookup.

    Returns:
        The set of wallet public ids visible to this principal at the
        current instant.
    """
    now = datetime.now(UTC)
    if has_global_read_permission(
        principal.role,
        principal.permissions,
        principal.permission_scope_version,
    ):
        rows = await repo.list_active_wallets(now)
    else:
        rows = await repo.list_readable_wallets_for_user(
            principal.user_public_id, principal.operator_public_ids, now
        )
    return {row["public_id"] for row in rows}


async def _apply_wallet_hint(
    payload: RefreshTokenPayload,
    principal: AuthPrincipal,
    repo: Repository,
) -> AuthPrincipal:
    """Apply an optional wallet hint to the authenticated principal.

    Permission-derived membership validation: a named set carrying
    global read authority sees every active wallet via
    ``list_active_wallets``; other sets see the READ plane via
    ``list_readable_wallets_for_user`` — their operators' scope grants
    UNION their personal ``wallet_user_read_grants`` rows. An
    ``active_wallet_public_id`` hint that is not in that visibility set
    (deleted, hidden, or outside grants/membership) is logged at ``INFO``
    and ignored so refresh falls back to the carried visible wallet or
    ``None`` rather than returning 404. Released clients such as iOS
    3.1.0 (30) persist ``active_wallet_public_id`` across sessions and
    treat 404 on refresh like 401, logging the user out; ignoring an
    unreadable hint preserves the session without ever minting a scope
    for a wallet the caller cannot read.

    The READ plane is the right gate here even though this runs under a
    POST, because the hint is validated against what the caller may SEE,
    not what they may trade — no trade authority is derived from
    ``active_wallet_public_id``. It is nonetheless more than a restored UI
    selection: it is an authorization input for
    ``_is_backtest_topic_allowed``, where it is the only wallet a caller
    without global scope may subscribe ``backtest.*`` frames for. A
    read-granted, membership-less user can therefore pin the hint to the
    read-granted wallet and receive that wallet's backtest stream. That is
    read authority conferring read visibility, deliberately.

    Any surface deriving WRITE authority from this hint must re-resolve it
    through the trade plane, and that requirement is CODE, not a promise
    made here: :func:`snapper.server.scoping.require_tradable_active_wallet`
    is the dependency every such surface declares, and it is pinned as a
    ``resolve_tradable_wallets`` call site in
    ``scripts/check_read_visibility_boundary.py`` so it cannot be deleted
    silently. An earlier revision of this docstring stated the rule and
    nothing enforced it, while ``POST /backtests/compare`` was already
    persisting rows against the hinted wallet — a read-granted
    ``AI_REVIEWER`` could write into a wallet it could only see. A checker
    cannot catch that class: the mint and the consumption are two
    different requests with no call-graph edge between them.

    When no hint is supplied (or an invisible hint is ignored), refresh
    re-validates the CARRIED claim against the same plane and drops it to
    ``None`` when it no longer resolves. Without that, mint-time
    validation was the only validation the claim ever got:
    ``_load_refresh_identity`` copies it onto the freshly built
    principal, the three documented zero-body callers refresh forever,
    and a revoked ``wallet_user_read_grants`` row therefore never
    reached the surfaces reading the claim. Dropping rather than 401-ing
    is deliberate — the session is still valid, only the wallet
    selection is gone, and the response projects
    ``active_wallet_public_id`` from the principal, so the client sees
    ``null`` and re-selects.

    This bounds claim staleness on the REST path to one access-token
    lifetime; it does not make revocation immediate, and it is not a
    substitute for consumption-time re-resolution. It does NOT bound the
    WebSocket path: in-place reauthentication replaces a connection's
    token timing without replacing the principal its handlers captured,
    so a socket can carry a revoked wallet across repeated refresh and
    reauthentication cycles. Closing that requires principal replacement
    plus subscription revalidation, which is a separate change; until it
    lands, a personal read grant must not be treated as promptly
    revocable on a live socket. The REST readers therefore also call
    :func:`snapper.server.scoping.resolve_readable_active_wallet` per
    request. The residual is the WebSocket path: a connection's
    principal is built once from the access token
    (``WebSocketAuthenticator``) and ``_is_backtest_topic_allowed``
    consumes the claim at subscribe time, so an already-open socket
    keeps its ``backtest.*`` subscription until the token behind it is
    replaced. That window is the access-token lifetime, not unbounded,
    and it is the same window every WS principal-snapshot family
    carries.

    Args:
        payload: Parsed optional refresh-token payload carrying any
            ``active_wallet_public_id`` hint or ``clear_active_wallet``
            flag.
        principal: Authenticated principal carrying the provisional
            wallet claim copied from the verified refresh token.
        repo: Repository for wallet-visibility lookups.

    Returns:
        Principal with ``active_wallet_public_id`` set to the visible
        hinted wallet, cleared to ``None``, preserved if the carried
        wallet remains readable, or cleared to ``None`` when neither
        resolves inside caller visibility.
    """
    if payload.clear_active_wallet:
        return principal.model_copy(update={"active_wallet_public_id": None})
    carried = principal.active_wallet_public_id
    if payload.active_wallet_public_id is None and carried is None:
        return principal
    readable_wallet_ids = await _readable_wallet_ids(principal, repo)
    if payload.active_wallet_public_id is not None:
        if payload.active_wallet_public_id in readable_wallet_ids:
            return principal.model_copy(
                update={"active_wallet_public_id": payload.active_wallet_public_id}
            )
        logger.info(
            "refresh: ignored invisible wallet hint: user_public_id={} wallet_public_id={}",
            principal.user_public_id,
            payload.active_wallet_public_id,
        )
    if carried is not None and carried not in readable_wallet_ids:
        return principal.model_copy(update={"active_wallet_public_id": None})
    return principal


async def _load_refresh_identity(
    request: Request,
    repo: Repository,
) -> _RefreshIdentity:
    """Verify one refresh token and resolve its current account principal.

    The wallet claim copied off the verified token is PROVISIONAL: it
    was validated when it was minted and has been carried across every
    refresh since. :func:`_apply_wallet_hint` re-validates it against
    the read plane before it is minted again, so the copy here is an
    input to that check rather than a decision. The token's permission
    scope and compatibility version accompany it so the read-plane
    check cannot temporarily restore the full role grant.
    """
    refresh_token_value = _extract_refresh_bearer_token(request) or request.cookies.get(
        "refresh_token"
    )
    if not refresh_token_value:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Refresh token not found",
        )
    token_manager = get_token_manager()
    token_data = await token_manager.verify_token_with_db(
        refresh_token_value,
        repo,
        expected_token_type=TOKEN_TYPE_REFRESH,
    )
    if not token_data or not token_data.jti.startswith(REFRESH_JTI_PREFIX):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid refresh token",
        )
    user_service = get_user_service()
    user = await user_service.get_user_by_id(token_data.sub)
    if not user:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=_USER_NOT_FOUND,
        )
    principal = await user_service.build_auth_principal(user)
    principal = _constrain_refresh_memberships(principal, token_data)
    principal = principal.model_copy(
        update={
            "active_wallet_public_id": token_data.active_wallet_public_id,
            "permissions": token_data.permissions,
            "permission_scope_version": token_data.permission_scope_version,
        }
    )
    return _RefreshIdentity(token_manager, token_data, user, principal)


def _constrain_refresh_memberships(
    principal: AuthPrincipal,
    token_data: TokenClaims,
) -> AuthPrincipal:
    """Prevent refresh rotation from widening role or desk authority.

    Args:
        principal: Current database-backed account principal.
        token_data: Verified refresh-token claims for the existing session.

    Returns:
        Principal carrying only desk memberships present in both sources,
        with a primary desk retained only while it remains authorized.

    Raises:
        HTTPException: The live account role differs from the signed session
            role and explicit authentication is required for the new grant.
    """
    if principal.role is not token_data.role:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=_SESSION_AUTHORITY_CHANGED,
        )
    live_operator_public_ids = set(principal.operator_public_ids)
    token_membership_public_ids = token_data.operator_membership_public_ids
    if token_membership_public_ids:
        retained_operator_public_ids = [
            operator_public_id
            for operator_public_id in token_data.operator_public_ids
            if operator_public_id in live_operator_public_ids
            and token_membership_public_ids.get(operator_public_id)
            == principal.operator_membership_public_ids.get(operator_public_id)
        ]
        retained_membership_public_ids = {
            operator_public_id: token_membership_public_ids[operator_public_id]
            for operator_public_id in retained_operator_public_ids
        }
    else:
        retained_operator_public_ids = [
            operator_public_id
            for operator_public_id in token_data.operator_public_ids
            if operator_public_id in live_operator_public_ids
        ]
        retained_membership_public_ids = {
            operator_public_id: principal.operator_membership_public_ids[operator_public_id]
            for operator_public_id in retained_operator_public_ids
            if operator_public_id in principal.operator_membership_public_ids
        }
    primary_operator_public_id = token_data.primary_operator_public_id
    if primary_operator_public_id not in retained_operator_public_ids:
        primary_operator_public_id = ""
    return principal.model_copy(
        update={
            "operator_public_ids": retained_operator_public_ids,
            "operator_membership_public_ids": retained_membership_public_ids,
            "primary_operator_public_id": primary_operator_public_id,
        }
    )


def _refresh_permissions(
    principal: AuthPrincipal,
    token_data: TokenClaims,
) -> set[Permission] | None:
    """Resolve refresh-token permissions under the carried scope version."""
    if token_data.permission_scope_version is None and token_data.permissions is None:
        return None
    return get_session_permissions(
        principal.role,
        token_data.permissions or [],
        token_data.permission_scope_version,
    )


async def _require_visible_winner_wallet(
    principal: AuthPrincipal,
    winner_claims: TokenClaims,
    repo: Repository,
) -> None:
    """Refuse to replay a concurrent winner whose wallet is no longer visible.

    The grace-window loser adopts the winner's already-minted pair, so its
    wallet claim never passes through :func:`_apply_wallet_hint` on this
    request. A read grant revoked between the two redemptions would
    otherwise be carried into a fresh wallet-scoped WS ticket. The pair
    cannot be re-minted here because the old refresh row is already
    redeemed, so the session must re-authenticate.

    Args:
        principal: Post-validation principal of the losing request.
        winner_claims: Verified access-token claims of the winner's pair.
        repo: Repository for the wallet visibility lookup.

    Raises:
        HTTPException: 401 when the winner's wallet claim is not visible
            to the principal at this instant.
    """
    wallet_public_id = winner_claims.active_wallet_public_id
    if wallet_public_id is None:
        return
    if wallet_public_id in await _readable_wallet_ids(principal, repo):
        return
    logger.info(
        "refresh: refused grace replay of invisible wallet: user_public_id={} wallet_public_id={}",
        principal.user_public_id,
        wallet_public_id,
    )
    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail=_SESSION_AUTHORITY_CHANGED,
    )


async def _rotate_refresh_tokens(
    identity: _RefreshIdentity,
    principal: AuthPrincipal,
    permissions: set[Permission] | None,
    repo: Repository,
) -> _RefreshRotation:
    """Rotate once or adopt the idempotent winner of a concurrent rotation.

    A grace-window loser re-serves the winner's pair only when that pair
    still verifies locally and its wallet claim is still visible. An
    expired, corrupted or blacklisted winner yields 401, so the loser never
    sets those cookies or mints a WS ticket under its own authority for a
    pair the server would reject.

    Raises:
        HTTPException: 401 when the refresh token was already redeemed
            without a replayable winner, or the winner cannot be verified
            or names a wallet that is no longer visible.
    """
    new_token_pair = identity.token_manager.create_tokens(
        principal,
        session_id=identity.claims.sid,
        permissions=permissions,
    )
    rotated_pair = await identity.token_manager.rotate_tokens(
        new_token_pair,
        principal.user_public_id,
        identity.claims.jti,
        repo,
    )
    if rotated_pair is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Refresh token already redeemed",
        )
    permission_values = (
        None if permissions is None else [permission.value for permission in permissions]
    )
    permission_scope_version: int | None = PERMISSION_SCOPE_VERSION
    if rotated_pair is new_token_pair:
        identity.token_manager.blacklist_token(identity.claims.jti)
    else:
        winner_claims = identity.token_manager.verify_token(rotated_pair.access_token)
        if winner_claims is None:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail=_SESSION_AUTHORITY_CHANGED,
            )
        await _require_visible_winner_wallet(principal, winner_claims, repo)
        principal = principal.model_copy(
            update={"active_wallet_public_id": winner_claims.active_wallet_public_id}
        )
        permission_values = winner_claims.permissions
        permission_scope_version = winner_claims.permission_scope_version
    return _RefreshRotation(
        rotated_pair,
        principal,
        permission_values,
        permission_scope_version,
    )


@router.post(
    "/refresh",
    openapi_extra=openapi_schema(RefreshTokenRequest, required=False),
)
async def refresh_token(
    request: Request,
    response: Response,
    body: Annotated[RefreshTokenRequest | None, Depends(optional_json_body(RefreshTokenRequest))],
    repo: Annotated[Repository, Depends(get_repository_dependency)],
) -> RefreshResponse:
    """Refresh session tokens with optional wallet-scope change.

    Order (verify → parse → validate → rotate → blacklist)
    1. Verify refresh-token signature + blacklist status.
    2. Parse optional body (422 on malformed UUID7 or mutually
       exclusive fields — fires before any DB work via Pydantic
       field + model validators on ``RefreshTokenPayload``).
    3. Role-branched wallet-membership validation (an invisible wallet
       hint is logged at ``INFO`` and ignored, keeping a still-visible
       carried wallet or falling back to ``None``).
    4. Mint new tokens from the post-validation principal, then
       call :meth:`TokenManager.rotate_tokens` which revokes the
       old refresh row AND inserts the new pair inside a SINGLE DB
       transaction. Outcome matrix
           Rowcount == 1 (atomic success): route continues.
           Rowcount == 0 (replay / unknown JTI): transaction
             rolls back and returns False → route raises 401.
           DB exception (connection reset, integrity error on
             the new-pair insert): the ``async with session()``
             scope rolls back; the exception propagates out of
             ``rotate_tokens`` and surfaces as a 5xx so the
             client can retry with the original refresh JWT
             no cookies / no successor tokens leaked.
    5. Seed the in-memory JTI blacklist AFTER the rotation commits
       so the grace-period window starts at the post-commit moment
       (cross-instance consistency).
    Response ``user.active_wallet_public_id`` is projected from
    ``principal.active_wallet_public_id`` (NOT ``token_data``) so
    a hinted refresh surfaces the NEW wallet, matching the
    freshly-minted token claims.
    Empty body preserved byte-identically for the three zero-body
    callers (``stores/auth.refreshToken``, WS ticket refresh
    ``apiClient.refreshAndRetry``): ``body is None`` → empty
    ``RefreshTokenPayload()`` → validation is a no-op.
    The refresh JWT is read from the
    ``Authorization: Bearer`` header FIRST and the ``refresh_token``
    cookie second. MCP / CLI clients without cookie jars use the
    header path exclusively. Passing ``?return_tokens=true``
    embeds the newly-minted access + refresh JWTs in the response
    body (in addition to the existing cookie set) so the same
    clients can rotate tokens without maintaining a cookie store.

    Args:
        request: FastAPI request with refresh_token cookie OR
            ``Authorization: Bearer`` header.
        response: FastAPI response for setting cookies.
        body: Optional refresh-token command envelope (``None`` on
            empty body).
        repo: Repository for wallet-membership lookups + atomic
            refresh rotation.

    Returns:
        RefreshResponse with new tokens, WS token, CSRF token, and
        user profile carrying ``active_wallet_public_id``.

    Raises:
        HTTPException: 401 if refresh token invalid / missing OR
            the refresh JTI has already been redeemed (replay).
        Exception: DB errors during ``rotate_tokens`` (integrity
            violation on the new pair, connection reset, etc.)
            propagate out — the atomic transaction has already
            rolled back so the old refresh JWT remains usable for
            retry. Surfaces to the client as a 5xx via FastAPI's
            default exception handler.
    """
    settings = request.app.state.settings
    identity = await _load_refresh_identity(request, repo)
    payload = RefreshTokenPayload() if body is None else body.payload
    principal = await _apply_wallet_hint(payload, identity.principal, repo)
    permissions = _refresh_permissions(principal, identity.claims)
    rotation = await _rotate_refresh_tokens(identity, principal, permissions, repo)
    rotated_pair = rotation.token_pair
    principal = rotation.principal
    csrf_manager = get_csrf_manager()
    csrf_token = csrf_manager.generate_token()
    cookie_secure = settings.session_secure
    cookie_samesite: Literal["lax", "strict"] = (
        "lax" if settings.session_same_site == "lax" else "strict"
    )
    response.set_cookie(
        key="refresh_token",
        value=rotated_pair.refresh_token,
        httponly=True,
        secure=cookie_secure,
        samesite=cookie_samesite,
        path=_AUTH_API_PATH,
        max_age=7 * 24 * 60 * 60,
    )
    response.set_cookie(
        key="access_token",
        value=rotated_pair.access_token,
        httponly=True,
        secure=cookie_secure,
        samesite=cookie_samesite,
    )
    response.set_cookie(
        key="csrf_token",
        value=csrf_token,
        httponly=False,
        secure=cookie_secure,
        samesite=cookie_samesite,
        path="/",
    )
    ws_token_service = get_ws_token_service()
    session_id = identity.claims.sid
    ws_token_result = ws_token_service.generate(
        user_id=identity.user.username,
        session_id=session_id,
        context=WsAuthorizationContext(
            active_wallet_public_id=rotation.principal.active_wallet_public_id,
            permissions=rotation.permission_values,
            permission_scope_version=rotation.permission_scope_version,
        ),
    )
    sid, seq, _pid, ts = _mint_provenance(request)
    user = _authenticated_session_profile(
        identity.user,
        principal,
        rotation.permission_values,
        rotation.permission_scope_version,
    )
    user = session_response_profile(request, response, user)
    return_tokens = _should_return_tokens(request)
    refresh_data = RefreshData(
        session_id=sid,
        sequence_id=seq,
        public_id=str(uuid7()),
        timestamp=ts,
        message="session refreshed",
        ws_token=ws_token_result.token,
        ws_token_exp=ws_token_result.expires_at,
        csrf_token=csrf_token,
        user=user,
        access_token=rotated_pair.access_token if return_tokens else None,
        refresh_token=rotated_pair.refresh_token if return_tokens else None,
    )
    return RefreshResponse(
        payload=refresh_data,
        session_id=sid,
        sequence_id=seq,
        public_id=str(uuid7()),
        timestamp=ts,
    )


def _get_authenticated_token_claims(
    request: Request,
    _user: Annotated[AuthPrincipal, Depends(require_authentication)],
) -> TokenClaims:
    """Surface the access-token claims attached by ``get_current_user``.

    The :func:`get_current_user` dependency stores the verified
    :class:`TokenClaims` on ``request.state.token_data`` after a
    successful Bearer / cookie auth. This dependency lifts that
    state into a route-level parameter so handlers can pull the
    session-id (``sid``) without reaching into ``request.state``
    directly. Routes that need the session-id chain
    ``Depends(_get_authenticated_token_claims)`` after
    ``Depends(require_authentication)``; the latter is also passed
    here so test suites can override this dependency in isolation
    without short-circuiting the auth chain.

    Args:
        request: FastAPI request whose ``state.token_data`` is read.
        _user: Authenticated principal (forces the auth chain to run
            before we look at ``request.state``).

    Returns:
        The :class:`TokenClaims` attached during authentication.

    Raises:
        HTTPException: 500 if the auth chain succeeded but
            ``request.state.token_data`` is unset or of the wrong
            type — points at a regression in the auth chain itself.
    """
    claims = getattr(request.state, "token_data", None)
    if not isinstance(claims, TokenClaims):
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Authenticated request is missing token claims state",
        )
    return claims


@router.post("/ws_token")
@limiter.limit(WS_TOKEN_RATE_LIMIT)
async def issue_ws_token(
    request: Request,
    current_user: Annotated[AuthPrincipal, Depends(require_authentication)],
    token_claims: Annotated[TokenClaims, Depends(_get_authenticated_token_claims)],
) -> WsTokenResponse:
    """Mint a one-shot WebSocket token from the access JWT's session.

    Authenticates the caller via the access bearer (header or cookie)
    via :func:`require_authentication` and returns a fresh ws_token
    bound to the access JWT's session.

    Per-IP rate limited at ``WS_TOKEN_RATE_LIMIT`` to cap reconnect-
    storm minting from a single source. The TTL of the returned
    ws_token is dictated by ``AppSettings.ws_token_ttl_seconds`` and
    surfaces both as ``ws_token_exp`` (absolute) and ``expires_in``
    (relative seconds) for client convenience.

    Args:
        request: FastAPI request (provides REST tracker provenance).
        current_user: Authenticated principal from the access bearer.
        token_claims: Access-token claims surfaced by
            :func:`_get_authenticated_token_claims`; supplies the
            session-id used to bind the minted ws_token.

    Returns:
        WsTokenResponse wrapping a single :class:`WsTokenData` payload
        with the fresh token, absolute expiration, and seconds-to-expiry.

    Raises:
        HTTPException: 401 from :func:`require_authentication` when
            the access bearer is absent or invalid; 429 from the
            limiter when the per-IP minute budget is exhausted.
    """
    ws_token_service = get_ws_token_service()
    ws_token_result = ws_token_service.generate(
        user_id=current_user.username,
        session_id=token_claims.sid,
        context=WsAuthorizationContext(
            active_wallet_public_id=token_claims.active_wallet_public_id,
            permissions=token_claims.permissions,
            permission_scope_version=token_claims.permission_scope_version,
        ),
    )
    sid, seq, _pid, ts = _mint_provenance(request)
    expires_in = max(0, int((ws_token_result.expires_at - ts).total_seconds()))
    ws_token_data = WsTokenData(
        session_id=sid,
        sequence_id=seq,
        public_id=str(uuid7()),
        timestamp=ts,
        message="ws_token issued",
        ws_token=ws_token_result.token,
        ws_token_exp=ws_token_result.expires_at,
        expires_in=expires_in,
    )
    return WsTokenResponse(
        payload=ws_token_data,
        session_id=sid,
        sequence_id=seq,
        public_id=str(uuid7()),
        timestamp=ts,
    )


@router.get("/me")
async def get_current_user_profile(
    request: Request,
    response: Response,
    current_user: Annotated[AuthPrincipal, Depends(require_authentication)],
) -> UserResponse:
    """Get current user's profile.

    Args:
        request: FastAPI request (provides REST tracker for provenance).
        response: Response headers preserving canonical role and client variance.
        current_user: Authenticated principal from dependency.

    Returns:
        UserResponse wrapping the current user's profile.

    Raises:
        HTTPException: 404 if user not found in database.
    """
    user_service = get_user_service()
    user = await user_service.get_user_with_operators(current_user.username)
    if not user:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=_USER_NOT_FOUND,
        )
    sid, seq, pid, ts = _mint_provenance(request)
    user = _authenticated_session_profile(
        user,
        current_user,
        current_user.permissions,
        current_user.permission_scope_version,
    )
    user = session_response_profile(request, response, user)
    return UserResponse(
        session_id=sid,
        sequence_id=seq,
        public_id=pid,
        timestamp=ts,
        payload=user,
    )


@router.post("/me/update", openapi_extra=openapi_schema(UpdateAuthMeRequest))
async def update_current_user_preferences(
    request: Request,
    current_user: Annotated[
        AuthPrincipal, Depends(require_permission(Permission.MANAGE_SELF_ACCOUNT))
    ],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
    body: Annotated[UpdateAuthMeRequest, Depends(json_body(UpdateAuthMeRequest))],
) -> UserResponse:
    """Update the caller's self-service preferences.

    Applies the caller's ``default_language`` preference. Mirrors the
    codebase's ``POST + verb`` admin endpoint shape
    (:func:`update_user` at ``POST /api/users/{user_id}/update``) so
    CORS stays untouched - ``POST`` is already in the allowlist and
    this route does not introduce REST ``PATCH`` semantics.

    Args:
        request: FastAPI request (provides REST tracker for provenance).
        current_user: Authenticated principal from dependency.
        _csrf: CSRF guard (cookie+header double-submit).
        body: Validated request envelope with ``default_language``.

    Returns:
        UserResponse wrapping the updated user profile.

    Raises:
        HTTPException: 404 if the caller's user row was not found, or 409
            if both attempts conflict with concurrent changes.
    """
    user_service = get_user_service()
    try:
        updated_user = await user_service.update_self_preferences(
            user_id=current_user.username,
            default_language=body.payload.default_language,
        )
    except UserAuthorityConflictError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    if not updated_user:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=_USER_NOT_FOUND,
        )
    sid, seq, pid, ts = _mint_provenance(request)
    updated_user = _authenticated_session_profile(
        updated_user,
        current_user,
        current_user.permissions,
        current_user.permission_scope_version,
    )
    return UserResponse(
        session_id=sid,
        sequence_id=seq,
        public_id=pid,
        timestamp=ts,
        payload=updated_user,
    )


@router.post("/logout")
async def logout(
    request: Request,
    response: Response,
) -> MessageResponse:
    """Logout and invalidate session.

    Clears all authentication cookies and invalidates tokens.

    Args:
        request: FastAPI request.
        response: FastAPI response for clearing cookies.

    Returns:
        MessageResponse confirming logout.
    """
    settings = request.app.state.settings
    refresh_token = request.cookies.get("refresh_token")
    access_token = request.cookies.get("access_token")
    csrf_token = request.cookies.get("csrf_token")
    token_manager = get_token_manager()
    csrf_manager = get_csrf_manager()
    if refresh_token:
        token_manager.invalidate_token(refresh_token)
    if access_token:
        token_manager.invalidate_token(access_token)
    if csrf_token:
        csrf_manager.invalidate_token(csrf_token)
    cookie_secure = settings.session_secure
    cookie_samesite: Literal["lax", "strict"] = (
        "lax" if settings.session_same_site == "lax" else "strict"
    )
    response.set_cookie(
        key="refresh_token",
        value="",
        httponly=True,
        secure=cookie_secure,
        samesite=cookie_samesite,
        path=_AUTH_API_PATH,
        max_age=0,
    )
    response.set_cookie(
        key="refresh_token",
        value="",
        httponly=True,
        secure=cookie_secure,
        samesite=cookie_samesite,
        path="/",
        max_age=0,
    )
    response.set_cookie(
        key="access_token",
        value="",
        httponly=True,
        secure=cookie_secure,
        samesite=cookie_samesite,
        max_age=0,
    )
    response.set_cookie(
        key="access_token",
        value="",
        httponly=True,
        secure=cookie_secure,
        samesite=cookie_samesite,
        path="/",
        max_age=0,
    )
    response.set_cookie(
        key="csrf_token",
        value="",
        httponly=True,
        secure=cookie_secure,
        samesite=cookie_samesite,
        path="/",
        max_age=0,
    )
    return _message_response(request, "Logged out successfully")


@router.get("/users")
async def get_users(
    request: Request,
    response: Response,
    current_user: Annotated[
        AuthPrincipal,
        Depends(require_any_permission(Permission.READ_USERS, Permission.MANAGE_USERS)),
    ],
    include_inactive: bool = False,
    as_of: datetime | None = None,
) -> UserDirectoryResponse:
    """List all users in the system.

    Args:
        request: FastAPI request (provides REST tracker for provenance).
        response: Response headers preserving canonical session identity.
        current_user: Authenticated user with user-directory read permission.
        include_inactive: Whether to include deactivated users.
        as_of: Optional point-in-time query timestamp (UTC).

    Returns:
        List of user profiles with total count.
    """
    user_service = get_user_service()
    users = await user_service.get_all_users(include_inactive=include_inactive, as_of=as_of)
    set_session_response_headers(response, current_user.role)
    sid, seq, pid, ts = _mint_provenance(request)
    return UserDirectoryResponse(
        session_id=sid,
        sequence_id=seq,
        public_id=pid,
        timestamp=ts,
        payload=[
            user.model_copy(
                update={
                    "role": client_response_role(request.headers.get("user-agent", ""), user.role)
                }
            )
            for user in users
        ],
        count=len(users),
    )


@router.get("/desks/{operator_public_id}/members")
async def list_desk_members(
    request: Request,
    response: Response,
    operator_public_id: str,
    current_user: Annotated[
        AuthPrincipal,
        Depends(
            require_any_permission(
                Permission.READ_DESK_MEMBERSHIPS, Permission.MANAGE_DESK_MEMBERSHIPS
            )
        ),
    ],
    as_of: Annotated[
        datetime | None,
        Query(description="Point-in-time desk-membership query (UTC)"),
    ] = None,
) -> UserListResponse:
    """List active human members of a desk the caller may read.

    Args:
        request: FastAPI request providing response provenance.
        response: Response headers preserving canonical session identity.
        operator_public_id: Public ID of the target desk.
        current_user: Caller holding desk-directory read permission.
        as_of: Optional point-in-time membership horizon.

    Returns:
        Desk-scoped member profiles with their total count.
    """
    user_service = get_user_service()
    try:
        members = await user_service.list_desk_members(
            principal=current_user,
            operator_public_id=operator_public_id,
            as_of=as_of,
        )
    except DeskMembershipAuthorizationError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc
    except DeskMembershipNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    set_session_response_headers(response, current_user.role)
    sid, seq, pid, ts = _mint_provenance(request)
    return UserListResponse(
        session_id=sid,
        sequence_id=seq,
        public_id=pid,
        timestamp=ts,
        payload=[
            member.model_copy(
                update={
                    "role": client_response_role(request.headers.get("user-agent", ""), member.role)
                }
            )
            for member in members
        ],
        count=len(members),
    )


@router.post("/desks/{operator_public_id}/members/{username:path}")
async def attach_viewer_to_desk(
    request: Request,
    operator_public_id: str,
    username: str,
    current_user: Annotated[
        AuthPrincipal,
        Depends(require_permission(Permission.MANAGE_DESK_MEMBERSHIPS)),
    ],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
) -> MessageResponse:
    """Attach a human VIEWER to a desk, effective at the target's next login.

    No bus event or live-principal rebuild is needed in this slice because
    existing credentials deliberately retain their current membership set.

    Args:
        request: FastAPI request providing response provenance.
        operator_public_id: Public ID of the target desk.
        username: Exact username of the human VIEWER target.
        current_user: Caller holding MANAGE_DESK_MEMBERSHIPS.
        _csrf: CSRF token validation.

    Returns:
        Idempotent attachment confirmation.

    Raises:
        HTTPException: 403 for a caller outside the target desk, 404 when
            the active user or desk is absent, or 422 for a non-VIEWER
            target including an AI delegate.
    """
    user_service = get_user_service()
    try:
        await user_service.attach_viewer_to_desk(
            principal=current_user,
            operator_public_id=operator_public_id,
            username=username,
        )
    except DeskMembershipAuthorizationError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc
    except DeskMembershipNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except DeskMembershipTargetError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=str(exc)
        ) from exc
    return _message_response(request, f"User '{username}' is attached to the desk")


@router.delete("/desks/{operator_public_id}/members/{username:path}")
async def detach_viewer_from_desk(
    request: Request,
    operator_public_id: str,
    username: str,
    current_user: Annotated[
        AuthPrincipal,
        Depends(require_permission(Permission.MANAGE_DESK_MEMBERSHIPS)),
    ],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
) -> MessageResponse:
    """Detach a human VIEWER and revoke all of the target's active sessions.

    Args:
        request: FastAPI request providing response provenance.
        operator_public_id: Public ID of the target desk.
        username: Exact username of the human VIEWER target.
        current_user: Caller holding MANAGE_DESK_MEMBERSHIPS.
        _csrf: CSRF token validation.

    Returns:
        Idempotent detachment confirmation.
    """
    user_service = get_user_service()
    try:
        await user_service.detach_viewer_from_desk(
            principal=current_user,
            operator_public_id=operator_public_id,
            username=username,
        )
    except DeskMembershipAuthorizationError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc
    except DeskMembershipNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except DeskMembershipTargetError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=str(exc)
        ) from exc
    return _message_response(request, f"User '{username}' is detached from the desk")


@router.post("/users", openapi_extra=openapi_schema(CreateUserRequest))
async def create_user(
    request: Request,
    current_user: Annotated[AuthPrincipal, Depends(require_permission(Permission.MANAGE_USERS))],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
    user_data: Annotated[CreateUserRequest, Depends(json_body(CreateUserRequest))],
) -> UserResponse:
    """Create a new user account.

    Args:
        request: FastAPI request (provides REST tracker for provenance).
        user_data: User creation payload with username, password, etc.
        current_user: Authenticated user with MANAGE_USERS permission.

    Returns:
        UserResponse wrapping the created user profile.

    Raises:
        HTTPException: If user creation fails.
    """
    user_service = get_user_service()
    try:
        new_user = await user_service.create_user(
            username=user_data.payload.username,
            password=user_data.payload.password,
            email=user_data.payload.email,
            role=user_data.payload.role,
            is_active=user_data.payload.is_active,
        )
        sid, seq, pid, ts = _mint_provenance(request)
        return UserResponse(
            session_id=sid,
            sequence_id=seq,
            public_id=pid,
            timestamp=ts,
            payload=new_user,
        )
    except ValueError as e:
        logger.warning("User creation failed: {}", str(e))
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, detail="User creation failed"
        ) from e


@router.post("/users/{user_id}/update", openapi_extra=openapi_schema(UpdateUserRequest))
async def update_user(
    request: Request,
    user_id: str,
    current_user: Annotated[AuthPrincipal, Depends(require_permission(Permission.MANAGE_USERS))],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
    user_data: Annotated[UpdateUserRequest, Depends(json_body(UpdateUserRequest))],
) -> UserResponse:
    """Update an existing user's profile.

    Args:
        request: FastAPI request (provides REST tracker for provenance).
        user_id: Target user ID.
        user_data: Update payload with optional email, role, is_active.
        current_user: Authenticated user with MANAGE_USERS permission.

    Returns:
        UserResponse wrapping the updated user profile.

    Raises:
        HTTPException: 404 if the user is absent, or 409 if account authority changed.
    """
    user_service = get_user_service()
    try:
        updated_user = await user_service.update_user(
            user_id=user_id,
            email=user_data.payload.email,
            role=user_data.payload.role,
            is_active=user_data.payload.is_active,
        )
    except UserAuthorityConflictError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    if not updated_user:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail=f"User with ID '{user_id}' not found"
        )
    sid, seq, pid, ts = _mint_provenance(request)
    return UserResponse(
        session_id=sid,
        sequence_id=seq,
        public_id=pid,
        timestamp=ts,
        payload=updated_user,
    )


@router.post("/users/{user_id}/deactivate", openapi_extra=openapi_schema(DeactivateUserRequest))
async def deactivate_user(
    request: Request,
    user_id: str,
    current_user: Annotated[AuthPrincipal, Depends(require_permission(Permission.MANAGE_USERS))],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
    body: Annotated[DeactivateUserRequest, Depends(json_body(DeactivateUserRequest))],
) -> MessageResponse:
    """Deactivate a user account through the canonical kill-switch flow.

    Resolves the username path segment to a `user_public_id` and
    delegates to `UserService.deactivate_user`, which is the SOLE
    publisher of `admin.user_deactivated`. The service
    layer also drives `TokenManager.revoke_user_sessions` synchronously
    so the local instance rejects subsequent requests immediately.

    Args:
        request: FastAPI request (provides REST tracker for provenance).
        user_id: Target user identified by username in the URL path.
        body: Request envelope; `body.payload.reason` is forwarded to
            the bus event for audit.
        current_user: Authenticated user with MANAGE_USERS permission.

    Returns:
        Success message.

    Raises:
        HTTPException: 400 when the caller targets their own account
            404 when no active user matches `user_id`, or 409 if account authority changed.
    """
    user_service = get_user_service()
    if user_id == current_user.username:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, detail="Cannot deactivate your own account"
        )
    profile = await user_service.get_user_by_id(user_id)
    if profile is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail=f"User with ID '{user_id}' not found"
        )
    try:
        success = await user_service.deactivate_user(profile.public_id, body.payload.reason)
    except UserAuthorityConflictError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    if not success:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail=f"User with ID '{user_id}' not found"
        )
    return _message_response(request, f"User '{user_id}' has been deactivated")


@router.post(
    "/users/{user_id}/change-password", openapi_extra=openapi_schema(ChangePasswordRequest)
)
@limiter.limit(ACCOUNT_CHANGE_RATE_LIMIT)
async def change_user_password(
    request: Request,
    user_id: str,
    current_user: Annotated[
        AuthPrincipal, Depends(require_permission(Permission.MANAGE_SELF_ACCOUNT))
    ],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
    password_data: Annotated[ChangePasswordRequest, Depends(json_body(ChangePasswordRequest))],
) -> MessageResponse:
    """Change a user's password.

    Self-service-capable users can change their own password. Admins can
    change any password.

    Args:
        request: FastAPI request (used by rate limiter).
        user_id: Target user ID.
        password_data: Current and new password.
        current_user: Authenticated user.

    Returns:
        Success message.

    Raises:
        HTTPException: If forbidden, the current password is invalid, the user is absent,
            or both attempts conflict with concurrent changes.
    """
    user_service = get_user_service()
    if user_id != current_user.username:
        user_permissions = get_effective_permissions(
            current_user.role,
            current_user.permissions,
            current_user.permission_scope_version,
        )
        if Permission.MANAGE_USERS not in user_permissions:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="You can only change your own password",
            )
    try:
        success = await user_service.change_password(
            user_id=user_id,
            old_password=password_data.payload.current_password,
            new_password=password_data.payload.new_password,
        )
    except UserAuthorityConflictError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    if not success:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Invalid current password or user not found",
        )
    return _message_response(request, "Password changed successfully")


@router.post(
    "/users/{user_id}/admin-reset-password", openapi_extra=openapi_schema(AdminResetPasswordRequest)
)
@limiter.limit(ACCOUNT_RESET_RATE_LIMIT)
async def admin_reset_user_password(
    request: Request,
    user_id: str,
    current_user: Annotated[AuthPrincipal, Depends(require_permission(Permission.MANAGE_USERS))],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
    password_data: Annotated[
        AdminResetPasswordRequest, Depends(json_body(AdminResetPasswordRequest))
    ],
) -> MessageResponse:
    """Admin endpoint to reset a user's password without current password.

    Args:
        request: FastAPI request (used by rate limiter).
        user_id: Target user ID.
        password_data: New password.
        current_user: Admin user with MANAGE_USERS permission.
        _csrf: CSRF token validation.

    Returns:
        Success message.

    Raises:
        HTTPException: If forbidden, the user is absent, or both attempts conflict
            with concurrent changes.
    """
    user_service = get_user_service()
    try:
        await user_service.admin_reset_password(user_id, password_data.payload.new_password)
        return _message_response(request, f"Password reset successfully for user {user_id}")
    except UserAuthorityConflictError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    except ValueError as e:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=_USER_NOT_FOUND,
        ) from e
    except Exception as e:
        logger.error("Failed to reset password for user {}: {}", user_id, str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to reset password",
        ) from e
