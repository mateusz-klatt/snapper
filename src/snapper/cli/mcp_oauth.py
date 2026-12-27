"""Operator CLI for registering, listing, re-scoping, and retiring MCP OAuth clients.

``provision-client`` and ``set-client-scopes`` read ``MCP_CHATGPT_READ_ONLY`` from the
bootstrap settings. While it is true (the default) they accept only the read-only scopes.
While it is false they accept the full closed 8-scope catalog, write scopes included.

``set-client-scopes`` replaces the allowed scopes of an existing client in place, keeping
its identifier and secret. ``--dry-run`` prints the change and commits nothing. A real
change also inserts one ``control`` audit row (``transport=cli``,
``message_type=mcp-oauth-set-client-scopes``) with the operator name, client, and old/new
scopes in the same transaction.

``list-clients`` only reads and never loads a secret hash. ``deactivate-client`` turns off
one client and revokes its grants and refresh tokens in one transaction, with one audit row
(``message_type=mcp-oauth-deactivate-client``). It takes the client row lock that consent,
code exchange, and refresh also take, so an exchange that commits first has its tokens
revoked and one that comes later finds no active client.

``deactivate-client --dry-run`` prints a digest of its plan. The real command needs that
digest and checks it under the lock before the first write, so a grant added after the
preview refuses the command. The digest also names the database, so a copy of the database
refuses it too. Unexpected failures of both commands show only the error
class and SQLSTATE, never the message, and leave the outcome open.
"""

import asyncio
import hashlib
import json
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from typing import Annotated
from typing import NoReturn

import typer
from sqlalchemy import case
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy import union_all
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.plans.settlement import PlanSettlementConfigError
from snapper.application.plans.settlement import settlement_database_endpoint
from snapper.cli.operator_support import database_identity
from snapper.cli.operator_support import failure_text
from snapper.cli.operator_support import refuse
from snapper.config.settings import get_bootstrap_settings
from snapper.core.json_types import JsonObject
from snapper.data.models import Control
from snapper.data.models import OAuthAuthorizationCode
from snapper.data.models import OAuthClient
from snapper.data.models import OAuthGrant
from snapper.data.models import OAuthRefreshToken
from snapper.data.repository import Repository
from snapper.data.repository import dispose_repositories
from snapper.data.repository import get_repository
from snapper.mcp.oauth.client_provisioning import OAuthClientNotFoundError
from snapper.mcp.oauth.client_provisioning import OAuthClientProvisioningError
from snapper.mcp.oauth.client_provisioning import OAuthClientProvisioningRequest
from snapper.mcp.oauth.client_provisioning import OAuthClientScopeChange
from snapper.mcp.oauth.client_provisioning import ProvisionedOAuthClient
from snapper.mcp.oauth.client_provisioning import build_oauth_client_provisioning_request
from snapper.mcp.oauth.client_provisioning import provision_oauth_client_request
from snapper.mcp.oauth.client_provisioning import validate_client_scopes
from snapper.mcp.oauth.scopes import oauth_scope_ceiling
from snapper.mcp.oauth.store import MCPOAuthStore
from snapper.mcp.oauth.transaction import OAuthTransaction
from snapper.mcp.oauth.transaction import OAuthTransactionConflictError
from snapper.messaging.infrastructure.publisher import SequenceTracker

SET_CLIENT_SCOPES_MESSAGE_TYPE = "mcp-oauth-set-client-scopes"
"""``message_type`` of the audit row written by ``set-client-scopes``."""

DEACTIVATE_CLIENT_MESSAGE_TYPE = "mcp-oauth-deactivate-client"
"""``message_type`` of the audit row written by ``deactivate-client``."""

DEACTIVATION_PLAN_VERSION = 2
"""Version hashed into the plan digest; raise it when the plan fields change."""

mcp_oauth_app = typer.Typer(
    add_completion=False,
    no_args_is_help=True,
    help="Provision, list, re-scope, and deactivate confidential MCP OAuth clients.",
)


@dataclass(frozen=True, slots=True)
class _ScopeChangeRequest:
    """One validated ``set-client-scopes`` invocation before opening the database."""

    client_id: str
    scopes: tuple[str, ...]
    operator: str
    dry_run: bool


@dataclass(frozen=True, slots=True)
class _ClientOverview:
    """Credential-free listing row of one registered client."""

    client_id: str
    client_name: str
    is_active: bool
    auth_method: str
    created_at: datetime
    live_grants: int
    last_token_at: datetime | None


@dataclass(frozen=True, slots=True)
class _DeactivationRequest:
    """One validated ``deactivate-client`` invocation before opening the database."""

    client_id: str
    operator: str
    dry_run: bool
    expected_digest: str | None


@dataclass(frozen=True, slots=True)
class _ClientDeactivation:
    """Result of one ``deactivate-client`` invocation."""

    action: str
    revoked_grants: int
    plan_digest: str | None = None


def _configured_ceiling() -> frozenset[str]:
    """Return the scope ceiling selected by bootstrap ``MCP_CHATGPT_READ_ONLY``."""
    return oauth_scope_ceiling(read_only=get_bootstrap_settings().mcp_chatgpt_read_only)


def _fatal(error: OAuthClientProvisioningError) -> NoReturn:
    """Render one safe provisioning refusal and exit nonzero."""
    typer.echo(f"refused: {error}", err=True)
    raise typer.Exit(code=1)


def _unconfirmed(error: Exception) -> NoReturn:
    """Report an unexpected failure without its text or a claim about the commit."""
    refuse(
        f"Operation failed ({failure_text(error)}). The outcome is unknown. "
        "Run list-clients to check the current status."
    )


def _operator_name(operator: str) -> str:
    """Return the trimmed operator name, refusing a blank one."""
    if not operator.strip():
        raise OAuthClientProvisioningError("--operator must not be empty")
    return operator.strip()


async def _provision(request: OAuthClientProvisioningRequest) -> ProvisionedOAuthClient:
    """Persist one validated request through the configured repository."""
    bootstrap = get_bootstrap_settings()
    repository = get_repository(bootstrap.db_url)
    try:
        return await provision_oauth_client_request(MCPOAuthStore(repository), request)
    finally:
        await dispose_repositories()


def _credential_document(result: ProvisionedOAuthClient) -> dict[str, str | list[str]]:
    """Build the one-time machine-readable credential document."""
    return {
        "client_id": result.client_id,
        "client_secret": result.client_secret,
        "client_name": result.client_name,
        "redirect_uris": list(result.redirect_uris),
        "token_endpoint_auth_method": result.token_endpoint_auth_method,
        "allowed_scopes": list(result.allowed_scopes),
    }


@mcp_oauth_app.command(name="provision-client")
def provision_client(
    client_name: Annotated[
        str,
        typer.Option("--name", help="Exact client name shown during consent."),
    ],
    redirect_uris: Annotated[
        list[str],
        typer.Option(
            "--redirect-uri",
            help="Exact registered callback URI. Repeat for additional callbacks.",
        ),
    ],
    auth_method: Annotated[
        str,
        typer.Option(
            "--auth-method",
            help="client_secret_basic or client_secret_post.",
        ),
    ] = "client_secret_basic",
    scopes: Annotated[
        list[str] | None,
        typer.Option(
            "--scope",
            help=(
                "Scope: snapper.read, offline_access, or snapper.account.read; with "
                "MCP_CHATGPT_READ_ONLY=false also snapper.propose, snapper.trade "
                "(places/cancels orders directly without web confirmation), "
                "snapper.futures (played futures tests), snapper.review.write, or "
                "snapper.research.write. Repeat as needed; "
                "defaults to snapper.read and offline_access."
            ),
        ),
    ] = None,
) -> None:
    """Create one client and print its nonrecoverable secret exactly once.

    Args:
        client_name: Exact display name shown during future consent.
        redirect_uris: Exact callback URIs accepted for this client.
        auth_method: Confidential token endpoint authentication method.
        scopes: Ordered scope ceiling, or the safe read-only default.

    Raises:
        typer.Exit: When metadata or unique persistence is refused.
    """
    try:
        request = build_oauth_client_provisioning_request(
            client_name=client_name,
            redirect_uris=redirect_uris,
            token_endpoint_auth_method=auth_method,
            allowed_scopes=scopes,
            scope_ceiling=_configured_ceiling(),
        )
        result = asyncio.run(_provision(request))
    except OAuthClientProvisioningError as error:
        _fatal(error)
    typer.echo("Save this credential now; client_secret cannot be recovered.", err=True)
    typer.echo(json.dumps(_credential_document(result), sort_keys=True))


def _scope_audit_payload(change: OAuthClientScopeChange, operator: str) -> str:
    """Serialize the audit document stored on the control row."""
    payload: JsonObject = {
        "client_id": change.client_id,
        "client_name": change.client_name,
        "new": list(change.new_scopes),
        "old": list(change.old_scopes),
        "operator": operator,
        "revoked_grant_ids": list(change.revoked_grant_ids),
    }
    return json.dumps(payload, sort_keys=True, separators=(",", ":"))


async def _live_grants(session: AsyncSession, client_id: str) -> list[OAuthGrant]:
    """Load the unrevoked grants of one locked client in a stable owner lock order."""
    rows = await session.scalars(
        select(OAuthGrant).where(OAuthGrant.client_id == client_id, OAuthGrant.revoked_at.is_(None))
    )
    return sorted(rows.all(), key=lambda grant: (grant.owner_user_public_id, grant.public_id))


def _audit_row(message_type: str, payload: str, now: datetime) -> Control:
    """Build the control row that records one committed operator change."""
    tracker = SequenceTracker()
    return Control(
        transport="cli",
        direction="inbound",
        message_type=message_type,
        outcome="ok",
        detail=None,
        payload=payload,
        client_session_id=None,
        client_public_id=None,
        session_id=tracker.session_id,
        sequence_id=tracker.next_sequence("cli.control"),
        timestamp=now,
    )


async def _apply_client_scope_change(
    repository: Repository, request: _ScopeChangeRequest
) -> OAuthClientScopeChange:
    """Lock the active client, retire grants losing scopes, update scopes, and audit."""
    new_scope_set = set(request.scopes)
    now = datetime.now(UTC)
    async with MCPOAuthStore(repository).begin_write_transaction() as session:
        tx = OAuthTransaction(session)
        client = await tx.client(request.client_id)
        if client is None:
            raise OAuthClientNotFoundError(f"no active OAuth client: {request.client_id}")
        revoked_ids = tuple(
            grant.public_id
            for grant in await _live_grants(session, client.client_id)
            if not set(grant.scopes) <= new_scope_set
        )
        change = OAuthClientScopeChange(
            client_id=client.client_id,
            client_name=client.client_name,
            old_scopes=tuple(client.allowed_scopes),
            new_scopes=request.scopes,
            revoked_grant_ids=revoked_ids,
        )
        if request.dry_run:
            await session.rollback()
            return change
        for grant_id in revoked_ids:
            await tx.revoke_grant(grant_id, now)
        client.allowed_scopes = list(request.scopes)
        session.add(
            _audit_row(
                SET_CLIENT_SCOPES_MESSAGE_TYPE, _scope_audit_payload(change, request.operator), now
            )
        )
        await session.commit()
        return change


async def _change_scopes(request: _ScopeChangeRequest) -> tuple[OAuthClientScopeChange, str]:
    """Apply one change through the configured repository and name its database."""
    db_url = get_bootstrap_settings().db_url
    try:
        return (
            await _apply_client_scope_change(get_repository(db_url), request),
            database_identity(db_url),
        )
    finally:
        await dispose_repositories()


@mcp_oauth_app.command(name="set-client-scopes")
def set_client_scopes(
    client_id: Annotated[
        str,
        typer.Option("--client-id", help="Exact identifier of the registered client."),
    ],
    scopes: Annotated[
        list[str],
        typer.Option(
            "--scope",
            help=(
                "Complete new scope set; repeat for each scope. Write scopes need "
                "MCP_CHATGPT_READ_ONLY=false and snapper.read is always required."
            ),
        ),
    ],
    operator: Annotated[
        str,
        typer.Option("--operator", help="Operator name recorded on the audit row."),
    ],
    dry_run: Annotated[
        bool,
        typer.Option("--dry-run", help="Print the change and commit nothing."),
    ] = False,
) -> None:
    """Replace the allowed scopes of one active client, keeping its identifier and secret.

    Narrowing takes effect immediately on token verification; widening takes effect
    only after the owner reconnects and approves the new scopes on the consent page.

    Args:
        client_id: Exact identifier of the registered client.
        scopes: Complete new ordered scope set.
        operator: Operator name recorded on the audit row.
        dry_run: Print the change and commit nothing.

    Raises:
        typer.Exit: When the scopes, operator, or client are refused.
    """
    try:
        operator_name = _operator_name(operator)
        request = _ScopeChangeRequest(
            client_id=client_id,
            scopes=validate_client_scopes(scopes, scope_ceiling=_configured_ceiling()),
            operator=operator_name,
            dry_run=dry_run,
        )
        change, database = asyncio.run(_change_scopes(request))
    except OAuthClientProvisioningError as error:
        _fatal(error)
    action = "dry-run" if dry_run else "changed"
    typer.echo(f"client_id={change.client_id} action={action}")
    typer.echo(f"old: {' '.join(change.old_scopes)}")
    typer.echo(f"new: {' '.join(change.new_scopes)}")
    typer.echo(f"revoked_grants={len(change.revoked_grant_ids)}")
    typer.echo(f"target database: {database}")


async def _client_overviews(repository: Repository) -> list[_ClientOverview]:
    """Read every registration without selecting a secret hash or a grant identity.

    Consuming a code and using a refresh token are the only events that issue tokens,
    so the later of the two is the last issue time, access-only exchanges included.
    """
    issued = union_all(
        select(
            OAuthAuthorizationCode.grant_public_id,
            OAuthAuthorizationCode.consumed_at.label("issued_at"),
        ),
        select(OAuthRefreshToken.grant_public_id, OAuthRefreshToken.used_at),
    ).subquery()
    live_grant = case((OAuthGrant.revoked_at.is_(None), OAuthGrant.public_id))
    statement = (
        select(
            OAuthClient.client_id,
            OAuthClient.client_name,
            OAuthClient.is_active,
            OAuthClient.token_endpoint_auth_method,
            OAuthClient.created_at,
            func.count(live_grant.distinct()),
            func.max(issued.c.issued_at),
        )
        .outerjoin(OAuthGrant, OAuthGrant.client_id == OAuthClient.client_id)
        .outerjoin(issued, issued.c.grant_public_id == OAuthGrant.public_id)
        .group_by(OAuthClient.id)
        .order_by(OAuthClient.created_at, OAuthClient.id)
    )
    async with repository.session() as session:
        return [_ClientOverview(*row) for row in await session.execute(statement)]


async def _list_clients() -> list[_ClientOverview]:
    """Read the overview through the configured repository."""
    try:
        return await _client_overviews(get_repository(get_bootstrap_settings().db_url))
    finally:
        await dispose_repositories()


@mcp_oauth_app.command(name="list-clients")
def list_clients() -> None:
    """List registered clients with their status, live grants, and last issued token.

    Read-only: prints one line per client, never a secret, hash, or grant identifier.

    Raises:
        typer.Exit: When the clients cannot be read.
    """
    try:
        clients = asyncio.run(_list_clients())
    except Exception as error:
        _unconfirmed(error)
    if not clients:
        typer.echo("no registered OAuth clients")
    for client in clients:
        last_token = client.last_token_at.isoformat() if client.last_token_at else "never"
        typer.echo(
            f"client_id={client.client_id} name={json.dumps(client.client_name)} "
            f"active={'yes' if client.is_active else 'no'} auth_method={client.auth_method} "
            f"created={client.created_at.isoformat()} live_grants={client.live_grants} "
            f"last_token_issued={last_token}"
        )


def _deactivation_digest(
    client: OAuthClient, operator: str, grant_ids: list[str], target_database: JsonObject
) -> str:
    """Hash the canonical plan that a preview shows and the real command must match."""
    plan: JsonObject = {
        "version": DEACTIVATION_PLAN_VERSION,
        "client_id": client.client_id,
        "is_active": client.is_active,
        "live_grant_ids": [*sorted(grant_ids)],
        "operator": operator,
        "target_database": target_database,
    }
    canonical = json.dumps(plan, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def _require_previewed_plan(digest: str, expected_digest: str | None) -> None:
    """Refuse a change whose current plan is not the one the operator previewed."""
    if expected_digest is None:
        raise OAuthClientProvisioningError(
            "--expected-digest is required. Run --dry-run and pass its plan_digest"
        )
    if expected_digest != digest:
        raise OAuthClientProvisioningError(
            "--expected-digest does not match the current plan. Run --dry-run again"
        )


async def _apply_client_deactivation(
    repository: Repository, request: _DeactivationRequest, target_database: JsonObject
) -> _ClientDeactivation:
    """Lock one client, check the previewed plan, revoke, turn off, and audit in one commit."""
    async with MCPOAuthStore(repository).begin_write_transaction() as session:
        tx = OAuthTransaction(session)
        client = await tx.client(request.client_id, active_only=False)
        if client is None:
            raise OAuthClientNotFoundError("no registered OAuth client matches --client-id")
        if not client.is_active:
            await session.rollback()
            return _ClientDeactivation(action="none", revoked_grants=0)
        grant_ids = [grant.public_id for grant in await _live_grants(session, client.client_id)]
        digest = _deactivation_digest(client, request.operator, grant_ids, target_database)
        if request.dry_run:
            await session.rollback()
            return _ClientDeactivation("dry-run", len(grant_ids), plan_digest=digest)
        _require_previewed_plan(digest, request.expected_digest)
        now = datetime.now(UTC)
        for grant_id in grant_ids:
            if not await tx.revoke_grant(grant_id, now):
                raise OAuthTransactionConflictError("a planned grant is no longer active")
        payload: JsonObject = {
            "client_id": client.client_id,
            "client_name": client.client_name,
            "operator": request.operator,
            "revoked_grant_ids": list(grant_ids),
        }
        document = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        await session.execute(
            update(OAuthClient)
            .where(OAuthClient.client_id == request.client_id)
            .values(is_active=False)
        )
        session.add(_audit_row(DEACTIVATE_CLIENT_MESSAGE_TYPE, document, now))
        await session.commit()
        return _ClientDeactivation(action="deactivated", revoked_grants=len(grant_ids))


async def _deactivate(request: _DeactivationRequest) -> tuple[_ClientDeactivation, str]:
    """Deactivate through the configured repository and name its database."""
    db_url = get_bootstrap_settings().db_url
    try:
        target_database = settlement_database_endpoint(db_url)
    except PlanSettlementConfigError as error:
        raise OAuthClientProvisioningError(str(error)) from error
    try:
        result = await _apply_client_deactivation(get_repository(db_url), request, target_database)
        return result, database_identity(db_url)
    except OAuthTransactionConflictError as error:
        raise OAuthClientProvisioningError(
            "an owner or grant changed concurrently; nothing was committed, run it again"
        ) from error
    finally:
        await dispose_repositories()


@mcp_oauth_app.command(name="deactivate-client")
def deactivate_client(
    client_id: Annotated[
        str,
        typer.Option("--client-id", help="Exact identifier of the registered client."),
    ],
    operator: Annotated[
        str,
        typer.Option("--operator", help="Operator name recorded on the audit row."),
    ],
    dry_run: Annotated[
        bool,
        typer.Option("--dry-run", help="Preview the effect and its digest without committing."),
    ] = False,
    expected_digest: Annotated[
        str | None,
        typer.Option(
            "--expected-digest",
            help="plan_digest of the checked dry run. Required without --dry-run.",
        ),
    ] = None,
) -> None:
    """Turn off one client and revoke all its grants and refresh tokens.

    Its access tokens stop working at once. An already inactive client is left as it is
    and reported as ``action=none``.

    Args:
        client_id: Exact identifier of the registered client.
        operator: Operator name recorded on the audit row.
        dry_run: Preview the effect and its digest without committing.
        expected_digest: Digest printed by the checked dry run.

    Raises:
        typer.Exit: When the operator, client, digest, or database URL is refused, an owner
            or grant changed at the same time, or the outcome could not be confirmed.
    """
    try:
        request = _DeactivationRequest(
            client_id=client_id,
            operator=_operator_name(operator),
            dry_run=dry_run,
            expected_digest=expected_digest,
        )
        result, database = asyncio.run(_deactivate(request))
    except OAuthClientProvisioningError as error:
        _fatal(error)
    except Exception as error:
        _unconfirmed(error)
    typer.echo(f"client_id={client_id} action={result.action}")
    typer.echo(f"revoked_grants={result.revoked_grants}")
    if result.plan_digest is not None:
        typer.echo(f"plan_digest={result.plan_digest}")
    typer.echo(f"target database: {database}")
