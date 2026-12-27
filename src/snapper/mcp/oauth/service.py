"""Dormant typed MCP OAuth transactions; no HTTP routes or runtime activation."""

import asyncio
import base64
import hashlib
import hmac
import re
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from uuid import uuid7

import bcrypt
from loguru import logger
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.ai_delegates.oauth_authority import lock_oauth_operator
from snapper.application.ai_delegates.oauth_authority import lock_oauth_owner
from snapper.application.ai_delegates.service import DelegateService
from snapper.application.ai_delegates.service import OAuthDelegateIdentity
from snapper.application.ai_delegates.service import OAuthDelegateRequest
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.permissions import get_effective_permissions
from snapper.auth.domain.permissions import get_oauth_permission_ceiling
from snapper.auth.schemas.tokens import MCPOAuthAccessTokenClaims
from snapper.auth.tokens import PERMISSION_SCOPE_VERSION
from snapper.auth.tokens import MCPOAuthAccessTokenRequest
from snapper.auth.tokens import TokenManager
from snapper.auth.tokens import hash_token
from snapper.data.models import OAuthAuthorizationCode
from snapper.data.models import OAuthAuthorizationRequest
from snapper.data.models import OAuthClient
from snapper.data.models import OAuthGrant
from snapper.data.models import OAuthRefreshToken
from snapper.data.repository import Repository
from snapper.mcp.oauth.contracts import MCPOAuthError
from snapper.mcp.oauth.contracts import MCPOAuthServiceConfig
from snapper.mcp.oauth.contracts import OAuthApprovedAuthorization
from snapper.mcp.oauth.contracts import OAuthAuthorizationRequestCreate
from snapper.mcp.oauth.contracts import OAuthCodeExchangeCommand
from snapper.mcp.oauth.contracts import OAuthConsentApprovalCommand
from snapper.mcp.oauth.contracts import OAuthConsentDenialCommand
from snapper.mcp.oauth.contracts import OAuthDeniedAuthorization
from snapper.mcp.oauth.contracts import OAuthPendingAuthorization
from snapper.mcp.oauth.contracts import OAuthPendingDescription
from snapper.mcp.oauth.contracts import OAuthRefreshExchangeCommand
from snapper.mcp.oauth.contracts import OAuthRefreshReuseDetectedError
from snapper.mcp.oauth.contracts import OAuthRevocationCommand
from snapper.mcp.oauth.contracts import OAuthTokenExchangeResult
from snapper.mcp.oauth.contracts import OAuthVerifiedAccess
from snapper.mcp.oauth.scopes import OFFLINE_ACCESS
from snapper.mcp.oauth.scopes import SNAPPER_ACCOUNT_READ
from snapper.mcp.oauth.scopes import SNAPPER_READ
from snapper.mcp.oauth.scopes import permissions_for_oauth_scopes
from snapper.mcp.oauth.scopes import validate_oauth_scopes
from snapper.mcp.oauth.store import MCPOAuthStore
from snapper.mcp.oauth.transaction import OAuthTransaction
from snapper.mcp.oauth.transaction import OAuthTransactionConflictError

REFRESH_REUSE_GRACE = timedelta(seconds=30)
"""How long a second use of a replaced refresh token is refused without revoking the grant.

Several sessions of one app can share a connection. After a restart they all find
the access token expired and refresh at the same moment. Taking that for theft cut
the connection until a person approved it again. The second request gets no tokens,
so every refresh token still has one successor at most. The time counts from the
rotation, and a repeat doesn't extend it.
"""

_PKCE_CHALLENGE = re.compile(r"[A-Za-z0-9_-]{43}\Z")
_PKCE_VERIFIER = re.compile(r"[A-Za-z0-9._~-]{43,128}\Z")
_BINDING_CONFLICT = (
    "UNIQUE constraint failed: oauth_grants.owner_user_public_id, "
    "oauth_grants.operator_public_id, oauth_grants.client_id"
)


def _binding_conflict(error: IntegrityError) -> bool:
    """Retry only the known active-binding uniqueness conflict after whole-TX rollback."""
    original = error.driver_exception
    diagnostic = getattr(original, "diag", None)
    constraint = getattr(original, "constraint_name", getattr(diagnostic, "constraint_name", None))
    postgres = (
        getattr(original, "sqlstate", None) == "23505"
        and constraint == "uq_oauth_grants_active_binding"
    )
    sqlite = (
        getattr(original, "sqlite_errorcode", None) == 2067 and str(original) == _BINDING_CONFLICT
    )
    return postgres or sqlite


class MCPOAuthService:
    """Own each OAuth unit of work and publish credentials only after its commit."""

    def __init__(
        self,
        *,
        repository: Repository,
        token_manager: TokenManager,
        config: MCPOAuthServiceConfig,
        delegate_service: DelegateService,
    ) -> None:
        """Bind existing persistence, token cryptography, and delegate authority services."""
        self.repository = repository
        self.token_manager = token_manager
        self.config = config
        self.delegate_service = delegate_service
        self.store = MCPOAuthStore(repository)

    def _resource(self, resource: str, grant: OAuthGrant | None = None) -> None:
        """Require an exact protected-resource identity before any consuming mutation."""
        if resource != self.config.resource or (grant is not None and grant.resource != resource):
            raise MCPOAuthError("invalid_resource")

    def _scopes(
        self, scopes: tuple[str, ...], client: OAuthClient, *, narrow_to_client: bool = False
    ) -> tuple[str, ...]:
        """Apply the configured scope ceiling and the registered client ceiling."""
        try:
            return validate_oauth_scopes(
                scopes,
                scope_ceiling=self.config.scope_ceiling,
                allowed_client_scopes=client.allowed_scopes,
                narrow_to_client=narrow_to_client,
            )
        except ValueError as error:
            raise MCPOAuthError("invalid_scope") from error

    @staticmethod
    async def _client(
        tx: OAuthTransaction, client_id: str, secret: str, method: str
    ) -> OAuthClient:
        """Lock and authenticate the exact active confidential client without storing its secret."""
        client = await tx.client(client_id)
        if client is None or method != client.token_endpoint_auth_method:
            raise MCPOAuthError("invalid_client")
        try:
            accepted = await asyncio.to_thread(
                bcrypt.checkpw, secret.encode("utf-8"), client.client_secret_hash.encode("ascii")
            )
        except (ValueError, UnicodeError) as error:
            raise MCPOAuthError("invalid_client") from error
        if not accepted:
            raise MCPOAuthError("invalid_client")
        return client

    @staticmethod
    def _redirect(client: OAuthClient, command: OAuthAuthorizationRequestCreate) -> str:
        """Resolve only an exact registered redirect, preserving whether it was supplied."""
        if command.redirect_uri_provided_explicitly != (command.redirect_uri is not None):
            raise MCPOAuthError("invalid_redirect_uri")
        redirect = command.redirect_uri
        if redirect is None:
            if len(client.redirect_uris) != 1:
                raise MCPOAuthError("invalid_redirect_uri")
            redirect = client.redirect_uris[0]
        if redirect not in client.redirect_uris:
            raise MCPOAuthError("invalid_redirect_uri")
        return redirect

    async def create_authorization_request(
        self, command: OAuthAuthorizationRequestCreate
    ) -> OAuthPendingAuthorization:
        """Persist one exact-client, resource-bound, S256 authorization request.

        Args:
            command: Exact client, resource, redirect, scopes and S256 challenge.

        Returns:
            The opaque pending request credential after commit.

        Raises:
            MCPOAuthError: If protocol identity, state or current authority is invalid.
        """
        self._resource(command.resource)
        if command.code_challenge_method != "S256" or not _PKCE_CHALLENGE.fullmatch(
            command.code_challenge
        ):
            raise MCPOAuthError("invalid_pkce")
        async with self.store.begin_write_transaction() as session:
            client = await OAuthTransaction(session).client(command.client_id)
            if client is None:
                raise MCPOAuthError("invalid_client")
            scopes = self._scopes(command.scopes, client, narrow_to_client=True)
            redirect = self._redirect(client, command)
            credential = self.token_manager.mint_oauth_refresh_token()
            now = datetime.now(UTC)
            session.add(
                OAuthAuthorizationRequest(
                    public_id=str(uuid7()),
                    request_hash=credential.token_hash,
                    client_id=client.client_id,
                    redirect_uri=redirect,
                    redirect_uri_provided_explicitly=command.redirect_uri_provided_explicitly,
                    scopes=list(scopes),
                    code_challenge=command.code_challenge,
                    resource=command.resource,
                    state=command.state,
                    created_at=now,
                    expires_at=now + timedelta(seconds=self.config.request_ttl_seconds),
                )
            )
            await session.commit()
            return OAuthPendingAuthorization(credential.token, self.config.request_ttl_seconds)

    async def _pending(
        self, tx: OAuthTransaction, raw_request_id: str
    ) -> tuple[OAuthAuthorizationRequest, OAuthClient]:
        """Use identity-only lookup, then client/request locks and fresh validity checks."""
        identity = await tx.request(raw_request_id, datetime.now(UTC), lock=False)
        if identity is None:
            raise MCPOAuthError("invalid_request")
        client = await tx.client(identity.client_id)
        request = await tx.request(raw_request_id, datetime.now(UTC))
        if client is None or request is None:
            raise MCPOAuthError("invalid_request")
        self._resource(request.resource)
        self._scopes(tuple(request.scopes), client)
        if request.redirect_uri not in client.redirect_uris or not _PKCE_CHALLENGE.fullmatch(
            request.code_challenge
        ):
            raise MCPOAuthError("invalid_request")
        return request, client

    async def describe_authorization_request(self, raw_request_id: str) -> OAuthPendingDescription:
        """Describe one pending request for the consent page without mutating anything.

        The opaque request credential is the only binding before consent: requests
        are created by the client redirect, before any Snapper login. Approval and
        denial re-check the full live owner and operator authority.

        Args:
            raw_request_id: Opaque pending request credential.

        Returns:
            Client name, requested scopes, resource and remaining lifetime.

        Raises:
            MCPOAuthError: If the request is unknown, resolved, expired or no longer valid.
        """
        async with self.repository.session() as session:
            tx = OAuthTransaction(session)
            now = datetime.now(UTC)
            request = await tx.request(raw_request_id, now, lock=False)
            if request is None:
                raise MCPOAuthError("invalid_request")
            client = await tx.client(request.client_id, lock=False)
            if client is None or request.redirect_uri not in client.redirect_uris:
                raise MCPOAuthError("invalid_request")
            self._resource(request.resource)
            scopes = self._scopes(tuple(request.scopes), client)
            return OAuthPendingDescription(
                client_name=client.client_name,
                scopes=scopes,
                resource=request.resource,
                expires_in=max(1, int((request.expires_at - now).total_seconds())),
                can_stay_connected=OFFLINE_ACCESS not in scopes
                and OFFLINE_ACCESS in client.allowed_scopes,
                access_expires_in=self.config.access_token_ttl_seconds,
            )

    async def approve_authorization_request(
        self, command: OAuthConsentApprovalCommand
    ) -> OAuthApprovedAuthorization:
        """Expose authority refusals as protocol errors after the unit of work rolls back.

        Args:
            command: Pending request credential, authenticated owner and explicit replacement decision.

        Returns:
            The one-time code, grant, exact redirect and state after commit.

        Raises:
            MCPOAuthError: If protocol identity, state or current authority is invalid.
        """
        try:
            return await self._approve_with_binding_retry(command)
        except PermissionError as error:
            raise MCPOAuthError("access_denied") from error

    async def _approve_with_binding_retry(
        self, command: OAuthConsentApprovalCommand
    ) -> OAuthApprovedAuthorization:
        """Retry only one independently committed binding winner after complete rollback."""
        try:
            return await self._approve_once(command)
        except IntegrityError as error:
            if not _binding_conflict(error):
                raise
        return await self._approve_once(command)

    async def _approve_once(
        self, command: OAuthConsentApprovalCommand
    ) -> OAuthApprovedAuthorization:
        """Commit delegate, grant, request resolution and code as one atomic consent."""
        async with self.store.begin_write_transaction() as session:
            request, client = await self._pending(OAuthTransaction(session), command.raw_request_id)
            scopes = self._approved_scopes(request, client, stay_connected=command.stay_connected)
            identity = await self.delegate_service.resolve_oauth_delegate_in_tx(
                session,
                command.owner,
                OAuthDelegateRequest(
                    client_id=client.client_id,
                    resource=request.resource,
                    scopes=scopes,
                    operator_public_id=command.operator_public_id,
                    label=command.label,
                    replace_existing_grant=command.replace_existing_grant,
                    scope_ceiling=self.config.scope_ceiling,
                ),
            )
            now = datetime.now(UTC)
            if request.expires_at <= now:
                raise MCPOAuthError("invalid_request")
            credential = self.token_manager.mint_oauth_refresh_token()
            code = self._build_authorization_code(
                request, scopes, identity.grant_public_id, credential.token, now
            )
            resolved = await self.store.approve_authorization_request_in_tx(
                session,
                command.raw_request_id,
                code=code,
                resolved_at=now,
                stay_connected=command.stay_connected,
            )
            if resolved is None:
                raise MCPOAuthError("invalid_request")
            await session.commit()
            return OAuthApprovedAuthorization(
                credential.token, identity.grant_public_id, request.redirect_uri, request.state
            )

    def _approved_scopes(
        self, request: OAuthAuthorizationRequest, client: OAuthClient, *, stay_connected: bool
    ) -> tuple[str, ...]:
        """Return the requested scopes, with ``offline_access`` only if the owner added it.

        ChatGPT asked for ``offline_access`` when it was added, but left it out when it
        reconnected. Without it there is no refresh token, so the connection ends with
        its first access token. The registration of the client still limits the choice.
        """
        requested = tuple(request.scopes)
        if not stay_connected or OFFLINE_ACCESS in requested:
            return requested
        return self._scopes((*requested, OFFLINE_ACCESS), client)

    def _build_authorization_code(
        self,
        request: OAuthAuthorizationRequest,
        scopes: tuple[str, ...],
        grant_id: str,
        raw_code: str,
        now: datetime,
    ) -> OAuthAuthorizationCode:
        """Build only the hash of a short-lived code linked to the exact approved request."""
        return OAuthAuthorizationCode(
            public_id=str(uuid7()),
            code_hash=hash_token(raw_code),
            grant_public_id=grant_id,
            redirect_uri=request.redirect_uri,
            redirect_uri_provided_explicitly=request.redirect_uri_provided_explicitly,
            code_challenge=request.code_challenge,
            code_challenge_method="S256",
            scopes=list(scopes),
            created_at=now,
            expires_at=now + timedelta(seconds=self.config.code_ttl_seconds),
        )

    async def deny_authorization_request(
        self, command: OAuthConsentDenialCommand
    ) -> OAuthDeniedAuthorization:
        """Deny once under current owner/operator authority without creating a grant.

        Args:
            command: Pending request credential and authenticated owner/operator authority.

        Returns:
            The exact registered callback and state for the error redirect, after commit.

        Raises:
            MCPOAuthError: If protocol identity, state or current authority is invalid.
        """
        try:
            async with self.store.begin_write_transaction() as session:
                tx = OAuthTransaction(session)
                request, _client = await self._pending(tx, command.raw_request_id)
                owner = await lock_oauth_owner(
                    session, command.owner, permissions_for_oauth_scopes(request.scopes)
                )
                await lock_oauth_operator(session, owner, command.operator_public_id)
                await tx.resolve_request(request, "denied", datetime.now(UTC))
                denied = OAuthDeniedAuthorization(request.redirect_uri, request.state)
                await session.commit()
                return denied
        except PermissionError as error:
            raise MCPOAuthError("access_denied") from error

    async def trusted_redirect(
        self, client_id: str, redirect_uri: str | None, *, provided_explicitly: bool
    ) -> str:
        """Resolve the exact registered callback before any authorize error redirect.

        Args:
            client_id: Untrusted client identifier from the authorize request.
            redirect_uri: Untrusted callback, or None when omitted.
            provided_explicitly: Whether the request carried a redirect_uri parameter.

        Returns:
            The registered callback that error redirects may target.

        Raises:
            MCPOAuthError: ``invalid_client`` or ``invalid_redirect_uri``; the caller
                must then answer directly and never redirect.
        """
        async with self.repository.session() as session:
            client = await OAuthTransaction(session).client(client_id, lock=False)
        if client is None:
            raise MCPOAuthError("invalid_client")
        probe = OAuthAuthorizationRequestCreate(
            client_id=client_id,
            redirect_uri=redirect_uri,
            scopes=(),
            code_challenge="",
            code_challenge_method="",
            resource=self.config.resource,
            redirect_uri_provided_explicitly=provided_explicitly,
        )
        return self._redirect(client, probe)

    def _mint_tokens(
        self, identity: OAuthDelegateIdentity, scopes: tuple[str, ...], client_id: str
    ) -> OAuthTokenExchangeResult:
        """Construct a scope-bound, audience-bound JWT privately, before the outer commit."""
        permissions = permissions_for_oauth_scopes(scopes) & get_oauth_permission_ceiling(
            identity.principal.role
        )
        signed = self.token_manager.create_mcp_oauth_access_token(
            MCPOAuthAccessTokenRequest(
                user=identity.principal,
                client_id=client_id,
                grant_id=identity.grant_public_id,
                issuer=self.config.issuer,
                audience=self.config.resource,
                scopes=scopes,
                issued_at=datetime.now(UTC),
                ttl_seconds=self.config.access_token_ttl_seconds,
                permissions=tuple(permissions),
            )
        )
        return OAuthTokenExchangeResult(signed.access_token, None, signed.expires_in, scopes)

    def _refresh_row(
        self, grant_id: str, scopes: tuple[str, ...], family_id: str | None = None
    ) -> tuple[str, OAuthRefreshToken]:
        """Build an opaque hash-only refresh successor without storing the raw credential."""
        credential = self.token_manager.mint_oauth_refresh_token()
        now = datetime.now(UTC)
        return credential.token, OAuthRefreshToken(
            public_id=str(uuid7()),
            token_hash=credential.token_hash,
            family_public_id=family_id or str(uuid7()),
            grant_public_id=grant_id,
            scopes=list(scopes),
            created_at=now,
            expires_at=now + timedelta(days=self.config.refresh_token_ttl_days),
        )

    async def _project(
        self, session: AsyncSession, grant: OAuthGrant
    ) -> OAuthDelegateIdentity | None:
        """Translate authority refusals without obscuring actual database failures."""
        try:
            return await self.delegate_service.project_oauth_grant_in_tx(session, grant)
        except (PermissionError, ValueError) as error:
            raise MCPOAuthError("access_denied") from error

    def _code_parameters(
        self, code: OAuthAuthorizationCode, grant: OAuthGrant, command: OAuthCodeExchangeCommand
    ) -> None:
        """Validate every non-consuming code parameter before claiming it."""
        self._resource(command.resource, grant)
        if code.consumed_at is not None or code.expires_at <= datetime.now(UTC):
            raise MCPOAuthError("invalid_grant")
        redirect_valid = command.redirect_uri == code.redirect_uri or (
            command.redirect_uri is None and not code.redirect_uri_provided_explicitly
        )
        if not redirect_valid or not _PKCE_VERIFIER.fullmatch(command.code_verifier):
            raise MCPOAuthError("invalid_grant")
        challenge = (
            base64.urlsafe_b64encode(hashlib.sha256(command.code_verifier.encode("ascii")).digest())
            .rstrip(b"=")
            .decode("ascii")
        )
        if code.code_challenge_method != "S256" or not hmac.compare_digest(
            challenge, code.code_challenge
        ):
            raise MCPOAuthError("invalid_grant")

    async def exchange_authorization_code(
        self, command: OAuthCodeExchangeCommand
    ) -> OAuthTokenExchangeResult:
        """Authenticate and validate once, then atomically consume the code and issue its family.

        Args:
            command: Client authentication, code, verifier, resource and exact redirect.

        Returns:
            An access token and optional initial refresh token after commit.

        Raises:
            MCPOAuthError: If protocol identity, state or current authority is invalid.
        """
        result = await self._exchange_code_once(command)
        if isinstance(result, MCPOAuthError):
            raise result
        return result

    async def _exchange_code_once(
        self, command: OAuthCodeExchangeCommand
    ) -> OAuthTokenExchangeResult | MCPOAuthError:
        """Keep every consuming mutation and access-token construction in one unit of work."""
        async with self.store.begin_write_transaction() as session:
            tx = OAuthTransaction(session)
            client = await self._client(
                tx, command.client_id, command.client_secret, command.auth_method
            )
            code = await tx.code(command.raw_code, lock=False)
            if code is None:
                raise MCPOAuthError("invalid_grant")
            grant = await tx.grant(code.grant_public_id, client.client_id, lock=False)
            if grant is None:
                raise MCPOAuthError("invalid_grant")
            self._code_parameters(code, grant, command)
            identity = await self._project(session, grant)
            if identity is None:
                await session.commit()
                return MCPOAuthError("invalid_grant")
            code = await tx.code(command.raw_code)
            if code is None:
                raise MCPOAuthError("invalid_grant")
            self._code_parameters(code, grant, command)
            scopes = self._scopes(tuple(code.scopes), client)
            if not set(scopes) <= set(grant.scopes):
                raise MCPOAuthError("invalid_scope")
            raw_refresh = None
            refresh_row = None
            if OFFLINE_ACCESS in scopes:
                raw_refresh, refresh_row = self._refresh_row(grant.public_id, scopes)
            consumed = await self.store.consume_authorization_code_in_tx(
                session,
                command.raw_code,
                client_id=client.client_id,
                consumed_at=datetime.now(UTC),
                refresh_token=refresh_row,
            )
            if consumed is None:
                raise MCPOAuthError("invalid_grant")
            minted = self._mint_tokens(identity, scopes, client.client_id)
            result = OAuthTokenExchangeResult(
                minted.access_token, raw_refresh, minted.expires_in, scopes
            )
            await session.commit()
            return result

    async def _refresh_context(
        self, tx: OAuthTransaction, command: OAuthRefreshExchangeCommand
    ) -> tuple[OAuthClient, OAuthGrant, OAuthRefreshToken, tuple[str, ...]]:
        """Validate client/resource/scopes before any replay-driven revocation."""
        client = await self._client(
            tx, command.client_id, command.client_secret, command.auth_method
        )
        predecessor = await tx.refresh(command.raw_refresh_token, lock=False)
        if predecessor is None:
            raise MCPOAuthError("invalid_grant")
        grant = await tx.grant(predecessor.grant_public_id, client.client_id, lock=False)
        if grant is None:
            raise MCPOAuthError("invalid_grant")
        self._resource(command.resource, grant)
        scopes = self._scopes(
            command.scopes if command.scopes is not None else tuple(predecessor.scopes), client
        )
        if not set(scopes) <= set(predecessor.scopes) or not set(scopes) <= set(grant.scopes):
            raise MCPOAuthError("invalid_scope")
        return client, grant, predecessor, scopes

    async def exchange_refresh_token(
        self, command: OAuthRefreshExchangeCommand
    ) -> OAuthTokenExchangeResult:
        """Return a rotation or report committed grant-wide replay revocation.

        A second use within ``REFRESH_REUSE_GRACE`` of a rotation is refused and changes
        nothing while the successor is unused. Any other second use revokes the whole
        grant. A conflict with another transaction starts the whole exchange over once.

        Args:
            command: Client authentication, predecessor credential, resource and optional narrower scopes.

        Returns:
            An access token and rotated refresh credential after commit.

        Raises:
            MCPOAuthError: If protocol identity, state or current authority is invalid, or
                ``temporarily_unavailable`` after a spared repeat or when both
                transactions conflict.
        """
        try:
            result = await self._exchange_refresh_with_retry(command)
        except OAuthTransactionConflictError as error:
            raise MCPOAuthError("temporarily_unavailable") from error
        if isinstance(result, MCPOAuthError):
            raise result
        return result

    async def _exchange_refresh_with_retry(
        self, command: OAuthRefreshExchangeCommand
    ) -> OAuthTokenExchangeResult | MCPOAuthError:
        """Start over once, from client authentication on, after a lost claim rolled back."""
        try:
            return await self._exchange_refresh_once(command)
        except OAuthTransactionConflictError:
            return await self._exchange_refresh_once(command)

    async def _exchange_refresh_once(
        self, command: OAuthRefreshExchangeCommand
    ) -> OAuthTokenExchangeResult | MCPOAuthError:
        """Consume one predecessor with one commit and no nested repository session."""
        async with self.store.begin_write_transaction() as session:
            tx = OAuthTransaction(session)
            client, grant, _predecessor, scopes = await self._refresh_context(tx, command)
            identity = await self._project(session, grant)
            if identity is None:
                await session.commit()
                return MCPOAuthError("invalid_grant")
            predecessor = await tx.refresh(command.raw_refresh_token)
            if predecessor is None or predecessor.revoked_at is not None:
                raise MCPOAuthError("invalid_grant")
            if predecessor.used_at is not None:
                if await self._is_concurrent_use(tx, predecessor):
                    logger.warning(
                        "MCP OAuth: refused a repeated refresh of client {!r}, kept grant {}",
                        client.client_name,
                        grant.public_id,
                    )
                    raise MCPOAuthError("temporarily_unavailable")
                await tx.revoke_grant(grant.public_id, datetime.now(UTC))
                await session.commit()
                logger.warning(
                    "MCP OAuth: a used refresh token of client {!r} came again, revoked grant {}",
                    client.client_name,
                    grant.public_id,
                )
                return OAuthRefreshReuseDetectedError("invalid_grant")
            if predecessor.expires_at <= datetime.now(UTC):
                raise MCPOAuthError("invalid_grant")
            raw_refresh, successor = self._successor(grant.public_id, scopes, predecessor)
            await tx.rotate_refresh(predecessor, successor, datetime.now(UTC))
            minted = self._mint_tokens(identity, scopes, client.client_id)
            result = OAuthTokenExchangeResult(
                minted.access_token, raw_refresh, minted.expires_in, scopes
            )
            await session.commit()
            if raw_refresh is None:
                logger.info(
                    "MCP OAuth: client {!r} refreshed without offline_access, "
                    "grant {} can't be renewed again",
                    client.client_name,
                    grant.public_id,
                )
            return result

    def _successor(
        self, grant_id: str, scopes: tuple[str, ...], predecessor: OAuthRefreshToken
    ) -> tuple[str | None, OAuthRefreshToken | None]:
        """Build a same-family successor only while ``offline_access`` is still granted.

        ``offline_access`` is the only authority to issue a refresh token. A valid
        narrowing that drops it is terminal: the predecessor is consumed and the
        exchange returns an access token alone.
        """
        if OFFLINE_ACCESS not in scopes:
            return None, None
        raw_refresh, successor = self._refresh_row(grant_id, scopes, predecessor.family_public_id)
        successor.expires_at = min(successor.expires_at, predecessor.expires_at)
        return raw_refresh, successor

    @staticmethod
    async def _is_concurrent_use(tx: OAuthTransaction, predecessor: OAuthRefreshToken) -> bool:
        """Report whether a used token was replaced only a moment ago by a still unused one.

        A token used up by an access-only exchange has no successor that another
        session could hold, so its second use always counts as replay.
        """
        used_at = predecessor.used_at
        if used_at is None or predecessor.replaced_by_public_id is None:
            return False
        if not timedelta(0) <= datetime.now(UTC) - used_at < REFRESH_REUSE_GRACE:
            return False
        return await tx.has_unused_successor(predecessor)

    async def revoke_token(self, command: OAuthRevocationCommand) -> None:
        """Revoke the whole grant behind one credential owned by the authenticated client.

        Revocation targets the grant and every refresh family attached to it, so
        no per-``jti`` state is needed. A refresh token is identified by its hash;
        an access token only by a valid signature with the exact issuer and
        audience. Unknown, invalid, already revoked or other-client credentials
        change nothing and still succeed, as RFC 7009 requires.

        Args:
            command: Client authentication and the credential to revoke.

        Raises:
            MCPOAuthError: ``invalid_client`` when authentication fails, or
                ``temporarily_unavailable`` when both transactions conflict.
        """
        try:
            await self._revoke_token_once(command)
            return
        except OAuthTransactionConflictError:
            pass
        try:
            await self._revoke_token_once(command)
        except OAuthTransactionConflictError as error:
            raise MCPOAuthError("temporarily_unavailable") from error

    async def _revoke_token_once(self, command: OAuthRevocationCommand) -> None:
        """Authenticate, resolve, and revoke in one fresh transaction.

        Args:
            command: Client authentication and the credential to revoke.

        Raises:
            MCPOAuthError: If client authentication fails.
            OAuthTransactionConflictError: If the owner version closes during the lock wait.
        """
        async with self.store.begin_write_transaction() as session:
            tx = OAuthTransaction(session)
            client = await self._client(
                tx, command.client_id, command.client_secret, command.auth_method
            )
            grant_id = await self._revocation_grant(tx, command)
            if grant_id is not None and await tx.grant(grant_id, client.client_id, lock=False):
                await tx.revoke_grant(grant_id, datetime.now(UTC))
            await session.commit()

    async def _revocation_grant(
        self, tx: OAuthTransaction, command: OAuthRevocationCommand
    ) -> str | None:
        """Resolve a live refresh hash or a verified access JWT to its grant identity.

        Expired and individually revoked refresh rows change nothing, matching the
        expired-access no-op. A used but unexpired predecessor still revokes its own
        grant: the client is authenticated and owns it. Replay detection stays in the
        exchange path and is unaffected.
        """
        refresh = await tx.refresh(command.raw_token, lock=False)
        if refresh is not None:
            live = refresh.revoked_at is None and refresh.expires_at > datetime.now(UTC)
            return refresh.grant_public_id if live else None
        claims = self.token_manager.verify_mcp_oauth_access_token(
            command.raw_token,
            issuer=self.config.issuer,
            audience=self.config.resource,
            client_id=command.client_id,
        )
        return claims.grant_id if claims is not None and claims.sid == claims.grant_id else None

    async def verify_access_token(self, raw_token: str) -> OAuthVerifiedAccess:
        """Perform an uncached live JWT/client/grant/current-permission intersection.

        Args:
            raw_token: Signed short-lived MCP OAuth access JWT.

        Returns:
            The live, scope-clamped principal and permissions for this exact grant.

        Raises:
            MCPOAuthError: If protocol identity, state or current authority is invalid.
        """
        claims = self.token_manager.verify_mcp_oauth_access_token(
            raw_token, issuer=self.config.issuer, audience=self.config.resource
        )
        if claims is None:
            raise MCPOAuthError("invalid_token")
        result = await self._verify_live(claims)
        if isinstance(result, MCPOAuthError):
            raise result
        return result

    async def _verify_live(
        self, claims: MCPOAuthAccessTokenClaims
    ) -> OAuthVerifiedAccess | MCPOAuthError:
        """Bind signed identities to the currently active client, owner, and exact delegate."""
        async with self.store.begin_write_transaction() as session:
            tx = OAuthTransaction(session)
            client = await tx.client(claims.client_id)
            grant = await tx.grant(claims.grant_id, claims.client_id, lock=False)
            if client is None or grant is None:
                raise MCPOAuthError("invalid_token")
            self._resource(grant.resource)
            identity = await self._project(session, grant)
            if identity is None:
                await session.commit()
                return MCPOAuthError("invalid_token")
            self._claims_identity(claims, grant, identity)
            try:
                signed_scopes = validate_oauth_scopes(
                    claims.scope.split(), scope_ceiling=self.config.scope_ceiling
                )
            except ValueError as error:
                raise MCPOAuthError("invalid_token") from error
            if not set(signed_scopes) <= set(grant.scopes) or not set(signed_scopes) <= set(
                client.allowed_scopes
            ):
                raise MCPOAuthError("invalid_token")
            scopes = self._scopes(signed_scopes, client)
            permissions = permissions_for_oauth_scopes(scopes) & get_effective_permissions(
                identity.principal.role, claims.permissions, claims.permission_scope_version
            )
            if not permissions:
                raise MCPOAuthError("access_denied")
            principal = identity.principal.model_copy(
                update={
                    "permissions": sorted(permission.value for permission in permissions),
                    "permission_scope_version": PERMISSION_SCOPE_VERSION,
                    "active_wallet_public_id": claims.active_wallet_public_id,
                }
            )
            offer_account_tools = self._offer_account_tools(client, grant, identity, permissions)
            await session.commit()
            return OAuthVerifiedAccess(
                principal,
                frozenset(permissions),
                grant.public_id,
                client.client_id,
                scopes,
                claims=claims,
                offer_account_tools=offer_account_tools,
            )

    def _offer_account_tools(
        self,
        client: OAuthClient,
        grant: OAuthGrant,
        identity: OAuthDelegateIdentity,
        permissions: frozenset[Permission],
    ) -> bool:
        """Check eligibility for a read-only discovery prompt on this request.

        Args:
            client: Active registration verified against the signed token.
            grant: Existing ordinary read grant. A reduced token on a broader grant is ineligible.
            identity: Current owner and delegate authority from this transaction.
            permissions: Effective permissions of the signed token.

        Returns:
            Whether the catalog may describe the three additional account tools.
        """
        return (
            bool(self.config.account_discovery_client_id)
            and client.client_id == self.config.account_discovery_client_id
            and SNAPPER_ACCOUNT_READ in self.config.scope_ceiling
            and SNAPPER_ACCOUNT_READ in client.allowed_scopes
            and set(grant.scopes) - {OFFLINE_ACCESS} == {SNAPPER_READ}
            and permissions_for_oauth_scopes([SNAPPER_READ]) <= permissions
            and identity.owner_can_read_account
            and Permission.READ_ACCOUNT_STATE
            in get_oauth_permission_ceiling(identity.principal.role)
        )

    @staticmethod
    def _claims_identity(
        claims: MCPOAuthAccessTokenClaims, grant: OAuthGrant, identity: OAuthDelegateIdentity
    ) -> None:
        """Refuse validly signed credentials whose subject, role, operator or grant linkage differs."""
        principal = identity.principal
        matches = (
            claims.sub == principal.user_public_id
            and claims.user_public_id == principal.user_public_id
            and claims.role == principal.role
            and claims.sid == grant.public_id
            and claims.operator_public_ids == principal.operator_public_ids
            and claims.primary_operator_public_id == principal.primary_operator_public_id
            and claims.operator_membership_public_ids == principal.operator_membership_public_ids
        )
        if not matches:
            raise MCPOAuthError("invalid_token")
