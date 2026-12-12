"""``snapper live-wallet-release`` - release one stuck live wallet reservation.

A reservation normally settles from Kraken's own evidence. This command is for
the rest: an order Kraken reports terminal without an executed quantity, or one
it accepted and no longer lists. The owner decides, and answers for, that the
order no longer adds exposure.

The operator must resolve to an active user whose role has the admin-only
``configure:system`` permission, so AI, delegate and service principals are
refused. Kraken is read under the wallet fence. The release and its ``control``
audit row (``transport=cli``, ``message_type=live-wallet-release``) commit in one
transaction. ``--dry-run`` runs every check and commits nothing.
"""

import asyncio
import json
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime

import typer
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade.live_wallet_reconciliation import KrakenWalletAdmission
from snapper.application.trade.live_wallet_reconciliation import WalletReleaseRefusedError
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.permissions import has_effective_permission
from snapper.auth.domain.roles import UserRole
from snapper.cli.operator_support import configured_repository
from snapper.cli.operator_support import database_identity
from snapper.cli.operator_support import failure_text
from snapper.cli.operator_support import parse_public_id
from snapper.cli.operator_support import refuse
from snapper.cli.operator_support import resolve_active_user
from snapper.config.credentials import CredentialResolver
from snapper.config.settings import get_bootstrap_settings
from snapper.core.json_types import JsonObject
from snapper.core.types import ExchangeEnum
from snapper.data.models import Control
from snapper.data.models import User
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import dispose_repositories
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.network.egress_context import egress_identity
from snapper.messaging.infrastructure.publisher import SequenceTracker

_COMMAND = "live-wallet-release"


@dataclass(frozen=True, slots=True)
class _Request:
    """One validated invocation."""

    wallet_id: str
    client_id: str
    operator: str
    reason: str
    dry_run: bool


async def _require_operator(session: AsyncSession, request: _Request) -> User:
    """Resolve the operator and refuse every role without system configuration rights."""
    user = await resolve_active_user(session, request.operator, lock=not request.dry_run)
    if user is None:
        raise WalletReleaseRefusedError("unknown operator")
    if user.role not in set(UserRole) or not has_effective_permission(
        UserRole(user.role), None, None, Permission.CONFIGURE_SYSTEM
    ):
        raise WalletReleaseRefusedError("the operator must be an administrator")
    return user


async def _release(repository: SQLAlchemyRepository, request: _Request) -> JsonObject:
    """Release and audit in one transaction, or roll the same work back for a dry run."""
    resolver = CredentialResolver(repository)
    credentials = await resolver.get_credentials(
        exchange=ExchangeEnum.KRAKEN, wallet_public_id=request.wallet_id
    )
    version = resolver.selected_version
    if version is None or not credentials.get("api_secret"):
        raise WalletReleaseRefusedError("the wallet has no usable Kraken credential")
    client = KrakenExchangeClient(credentials.get("api_key"), credentials["api_secret"])
    with egress_identity(
        exchange=ExchangeEnum.KRAKEN,
        traffic_class="private",
        owner="executor",
        operation="live_wallet_release",
    ):
        async with client, repository.live_wallet_writer(request.wallet_id) as session:
            operator = await _require_operator(session, request)
            evidence = await KrakenWalletAdmission(repository, client, version).release(
                session, request.client_id
            )
            audit = evidence | {
                "operator_public_id": operator.public_id,
                "operator": operator.username,
                "wallet_public_id": request.wallet_id,
                "client_order_id": request.client_id,
                "reason": request.reason,
            }
            if request.dry_run:
                await session.rollback()
                return audit
            tracker = SequenceTracker()
            session.add(
                Control(
                    transport="cli",
                    direction="inbound",
                    message_type=_COMMAND,
                    outcome="ok",
                    detail=None,
                    payload=json.dumps(audit, sort_keys=True, separators=(",", ":")),
                    client_session_id=None,
                    client_public_id=None,
                    session_id=tracker.session_id,
                    sequence_id=tracker.next_sequence("cli.control"),
                    timestamp=datetime.now(UTC),
                )
            )
            await session.commit()
            return audit


async def _execute(request: _Request) -> None:
    """Run one invocation and print the venue evidence it relied on."""
    try:
        db_url = get_bootstrap_settings().db_url
        try:
            audit = await _release(configured_repository(db_url), request)
        finally:
            await dispose_repositories()
    except WalletReleaseRefusedError as error:
        refuse(f"refused: {error}")
    except Exception as error:
        refuse(f"refused: Kraken or the wallet could not be read: {failure_text(error)}")
    typer.echo(f"action={'dry-run' if request.dry_run else 'released'}")
    typer.echo(json.dumps(audit, sort_keys=True))
    typer.echo(f"target database: {database_identity(db_url)}")


def live_wallet_release(
    wallet: str = typer.Option(..., "--wallet", help="Live wallet public id"),
    client_order_id: str = typer.Option(
        ..., "--client-order-id", help="Client order id of the stuck reservation"
    ),
    operator: str = typer.Option(..., "--operator", help="Public id or username of an admin"),
    reason: str = typer.Option(..., "--reason", help="Why the order adds no more exposure"),
    dry_run: bool = typer.Option(False, "--dry-run", help="Run every check and write nothing"),
) -> None:
    """Release one live wallet reservation that Kraken's evidence cannot settle.

    Args:
        wallet: Live wallet public id.
        client_order_id: Client order id of the reservation.
        operator: Administrator who takes the decision.
        reason: Justification stored on the audit row.
        dry_run: Run every check without writing.

    Raises:
        typer.Exit: Refusals and failures exit 1.
    """
    wallet_id = parse_public_id(wallet.strip())
    if wallet_id is None:
        refuse("refused: --wallet must be a public id")
    values = (client_order_id.strip(), operator.strip(), reason.strip())
    if not all(values):
        refuse("refused: --client-order-id, --operator and --reason must not be blank")
    asyncio.run(_execute(_Request(wallet_id, *values, dry_run)))
