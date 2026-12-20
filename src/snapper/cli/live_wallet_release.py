"""``snapper live-wallet-release`` - release one stuck live wallet reservation.

A reservation normally settles from Kraken's own evidence. This command is for
the rest: an order Kraken reports terminal without an executed quantity, or one
it accepted and no longer lists. The owner decides, and answers for, that the
order no longer adds exposure.

A wallet whose key now names another Kraken account stays refused while orders
of the old account are unresolved. If that account is unreachable, the owner can
release each of them with ``--old-account-unreachable``. Nothing can be verified
there, so the option is never implied and the audit row records it.

The operator must resolve to an active user whose role has the admin-only
``configure:system`` permission, so AI, delegate and service principals are
refused. Kraken is read under the wallet fence. The release and its ``control``
audit row (``transport=cli``, ``message_type=live-wallet-release``) commit in one
transaction. ``--dry-run`` runs every check and commits nothing.
"""

import asyncio
import json
from collections.abc import Sequence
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
from snapper.cli.operator_support import RefusingParser
from snapper.cli.operator_support import UsageError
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
    account_lost: bool
    dry_run: bool


async def _require_operator(session: AsyncSession, request: _Request) -> User:
    """Resolve the operator and refuse every role without system configuration rights."""
    user = await resolve_active_user(session, request.operator, lock=not request.dry_run)
    if user is None:
        raise WalletReleaseRefusedError("unknown operator")
    if not _may_configure_system(user):
        raise WalletReleaseRefusedError("the operator must be an administrator")
    return user


def _may_configure_system(user: User) -> bool:
    """Project the stored role to effective permissions and ask for system configuration."""
    try:
        named_set = UserRole(user.role)
    except ValueError:
        return False
    return has_effective_permission(named_set, None, None, Permission.CONFIGURE_SYSTEM)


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
                session,
                request.client_id,
                account_lost=request.account_lost,
                dry_run=request.dry_run,
            )
            audit: JsonObject = {
                **evidence,
                "operator_public_id": operator.public_id,
                "operator": operator.username,
                "wallet_public_id": request.wallet_id,
                "client_order_id": request.client_id,
                "reason": request.reason,
                "old_account_unreachable": request.account_lost,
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


def _request(argv: Sequence[str]) -> _Request:
    """Parse and validate the options, or refuse."""
    parser = RefusingParser(
        prog="snapper live-wallet-release",
        description="Release one live wallet reservation that Kraken's evidence cannot settle.",
        allow_abbrev=False,
    )
    parser.add_argument("--wallet", required=True, help="Live wallet public id")
    parser.add_argument(
        "--client-order-id", required=True, help="Client order id of the stuck reservation"
    )
    parser.add_argument("--operator", required=True, help="Public id or username of an admin")
    parser.add_argument("--reason", required=True, help="Why the order adds no more exposure")
    parser.add_argument(
        "--old-account-unreachable",
        action="store_true",
        help="Release an order of a Kraken account this wallet can no longer reach",
    )
    parser.add_argument("--dry-run", action="store_true", help="Run every check and write nothing")
    try:
        given = parser.parse_args(argv)
    except UsageError as error:
        refuse(f"refused: {error}")
    wallet_id = parse_public_id(str(given.wallet).strip())
    if wallet_id is None:
        refuse("refused: --wallet must be a public id")
    values = [str(text).strip() for text in (given.client_order_id, given.operator, given.reason)]
    if not all(values):
        refuse("refused: --client-order-id, --operator and --reason must not be blank")
    return _Request(
        wallet_id, values[0], values[1], values[2], given.old_account_unreachable, given.dry_run
    )


def live_wallet_release(ctx: typer.Context) -> None:
    """Release one live wallet reservation that Kraken's evidence cannot settle.

    Options, read by this command's own parser (``--help`` lists them):
    ``--wallet``, ``--client-order-id``, ``--operator``, ``--reason``,
    ``--old-account-unreachable`` and ``--dry-run``.

    Args:
        ctx: Context whose extra arguments are the command's options.

    Raises:
        typer.Exit: Refusals and failures exit 1.
    """
    asyncio.run(_execute(_request(ctx.args)))
