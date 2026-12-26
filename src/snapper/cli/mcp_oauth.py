"""Operator CLI for pre-registering confidential MCP OAuth clients and updating their scopes.

Both commands read ``MCP_CHATGPT_READ_ONLY`` from the bootstrap settings. While it is
true (the default) they accept only the read-only scopes. While it is false they accept
the full closed 7-scope catalog, write scopes included.

``set-client-scopes`` replaces the allowed scopes of an existing client in place, keeping
its identifier and secret. ``--dry-run`` prints the change and commits nothing. A real
change also inserts one ``control`` audit row (``transport=cli``,
``message_type=mcp-oauth-set-client-scopes``) with the operator name, client, and old/new
scopes in the same transaction.
"""

import asyncio
import json
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from typing import Annotated
from typing import NoReturn

import typer
from sqlalchemy import select

from snapper.cli.operator_support import database_identity
from snapper.config.settings import get_bootstrap_settings
from snapper.core.json_types import JsonObject
from snapper.data.models import Control
from snapper.data.models import OAuthGrant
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
from snapper.messaging.infrastructure.publisher import SequenceTracker

SET_CLIENT_SCOPES_MESSAGE_TYPE = "mcp-oauth-set-client-scopes"
"""``message_type`` of the audit row written by ``set-client-scopes``."""

mcp_oauth_app = typer.Typer(
    add_completion=False,
    no_args_is_help=True,
    help="Provision confidential clients and manage scopes for the MCP OAuth server.",
)


@dataclass(frozen=True, slots=True)
class _ScopeChangeRequest:
    """One validated ``set-client-scopes`` invocation before opening the database."""

    client_id: str
    scopes: tuple[str, ...]
    operator: str
    dry_run: bool


def _configured_ceiling() -> frozenset[str]:
    """Return the scope ceiling selected by bootstrap ``MCP_CHATGPT_READ_ONLY``."""
    return oauth_scope_ceiling(read_only=get_bootstrap_settings().mcp_chatgpt_read_only)


def _fatal(error: OAuthClientProvisioningError) -> NoReturn:
    """Render one safe provisioning refusal and exit nonzero."""
    typer.echo(f"refused: {error}", err=True)
    raise typer.Exit(code=1)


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
                "snapper.review.write, or snapper.research.write. Repeat as needed; "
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


async def _apply_client_scope_change(
    repository: Repository, request: _ScopeChangeRequest
) -> OAuthClientScopeChange:
    """Lock the active client, retire grants losing scopes, update scopes, and audit."""
    tracker = SequenceTracker()
    new_scope_set = set(request.scopes)
    now = datetime.now(UTC)
    async with MCPOAuthStore(repository).begin_write_transaction() as session:
        tx = OAuthTransaction(session)
        client = await tx.client(request.client_id)
        if client is None:
            raise OAuthClientNotFoundError(f"no active OAuth client: {request.client_id}")
        active_grants = list(
            (
                await session.execute(
                    select(OAuthGrant).where(
                        OAuthGrant.client_id == client.client_id,
                        OAuthGrant.revoked_at.is_(None),
                    )
                )
            )
            .scalars()
            .all()
        )
        affected = sorted(
            (grant for grant in active_grants if not set(grant.scopes) <= new_scope_set),
            key=lambda grant: (grant.owner_user_public_id, grant.public_id),
        )
        revoked_ids = tuple(grant.public_id for grant in affected)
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
            Control(
                transport="cli",
                direction="inbound",
                message_type=SET_CLIENT_SCOPES_MESSAGE_TYPE,
                outcome="ok",
                detail=None,
                payload=_scope_audit_payload(change, request.operator),
                client_session_id=None,
                client_public_id=None,
                session_id=tracker.session_id,
                sequence_id=tracker.next_sequence("cli.control"),
                timestamp=now,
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
        if not operator.strip():
            raise OAuthClientProvisioningError("--operator must not be empty")
        request = _ScopeChangeRequest(
            client_id=client_id,
            scopes=validate_client_scopes(scopes, scope_ceiling=_configured_ceiling()),
            operator=operator.strip(),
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
