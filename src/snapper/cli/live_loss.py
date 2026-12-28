"""Manage the automatic live loss halt from the shell.

The commands use the live loss application services and write audit rows with
``transport=cli``. The operator must resolve to an active user with permission
to reset the live halt.
"""

import asyncio
import json
from collections.abc import Awaitable
from collections.abc import Callable
from dataclasses import asdict
from dataclasses import dataclass
from functools import partial
from typing import Annotated

import typer
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import LiveHaltAuditedRefusalError
from snapper.application.trade.live_halt import LiveHaltRequestError
from snapper.application.trade.live_halt import commit_live_halt_write
from snapper.application.trade.live_halt import reserve_live_halt_write
from snapper.application.trade.live_loss_admin import LiveLossStatus
from snapper.application.trade.live_loss_admin import LossAdminRequest
from snapper.application.trade.live_loss_admin import audit_funding_refusal
from snapper.application.trade.live_loss_admin import confirm_funding
from snapper.application.trade.live_loss_admin import live_loss_status
from snapper.application.trade.live_loss_admin import re_anchor
from snapper.application.trade.live_loss_admin import reclassify_futures_results
from snapper.application.trade.live_loss_admin import seal_anchor
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.permissions import has_effective_permission
from snapper.auth.domain.roles import UserRole
from snapper.cli.operator_support import RefusingParser
from snapper.cli.operator_support import UsageError
from snapper.cli.operator_support import database_identity
from snapper.cli.operator_support import parse_public_id
from snapper.cli.operator_support import refuse
from snapper.cli.operator_support import resolve_active_user
from snapper.config.settings import get_bootstrap_settings
from snapper.data.repository import Repository
from snapper.data.repository import dispose_repositories
from snapper.data.repository import get_repository

live_loss_app = typer.Typer(help="Automatic loss halt of the live Kraken wallet")

_Wallet = Annotated[str, typer.Option(help="Live wallet public id")]
_Reason = Annotated[str, typer.Option(help="Reason recorded in the anchor and the audit")]
_Operator = Annotated[str, typer.Option(help="Public id or username of an admin")]
_WITHDRAWAL_HELP = "Required after checking Kraken for pending withdrawals. Confirm none remain."
_Settled = Annotated[
    bool,
    typer.Option("--confirm-no-pending-withdrawals", help=_WITHDRAWAL_HELP),
]
_Anchor = Annotated[str, typer.Option(help="Anchor id shown by the status")]

type _Action = Callable[[AsyncSession, LossAdminRequest], Awaitable[LiveLossStatus]]
type _AuditRefusal = Callable[
    [AsyncSession, LossAdminRequest, LiveHaltRequestError], Awaitable[None]
]


@dataclass(frozen=True, slots=True)
class _ChangeOptions:
    """Settlement and refusal handling for one CLI action."""

    settled: bool = False
    audit_refusal: _AuditRefusal | None = None


def _run(read: Callable[[Repository], Awaitable[list[LiveLossStatus]]]) -> None:
    """Run one command against the configured database and print the status."""

    async def execute() -> list[LiveLossStatus]:
        """Reach the database and close its pool afterwards."""
        db_url = get_bootstrap_settings().db_url
        typer.echo(f"Target database {database_identity(db_url)}", err=True)
        try:
            return await read(get_repository(db_url))
        finally:
            await dispose_repositories()

    try:
        statuses = asyncio.run(execute())
    except LiveHaltRequestError as exc:
        refuse(f"{exc.code}: {exc}")
    except Exception as exc:
        refuse(f"Could not complete the live loss command: {type(exc).__name__}")
    typer.echo(json.dumps([asdict(status) for status in statuses], indent=2, default=str))


def _change(
    action: _Action, wallet: str, reason: str, operator: str, options: _ChangeOptions
) -> None:
    """Authorize the operator and commit one action in the same transaction."""
    wallet_id = parse_public_id(wallet.strip())
    if wallet_id is None:
        refuse("refused: --wallet must be a public id")

    async def act(session: AsyncSession) -> LiveLossStatus:
        """Resolve the operator under the writer lock, then act."""
        await reserve_live_halt_write(session)
        name = operator.strip()
        user = await resolve_active_user(session, name, lock=True)
        actor = LiveHaltActor("operator", name if user is None else user.public_id, "cli")
        request = LossAdminRequest(wallet_id, reason, actor, options.settled)
        if user is None or not _may_reset(user.role):
            error = LiveHaltRequestError(
                "live_loss_human_only", "The operator must be an active administrator"
            )
            if options.audit_refusal is not None:
                await options.audit_refusal(session, request, error)
                raise LiveHaltAuditedRefusalError(error.code, str(error))
            raise error
        return await action(session, request)

    async def commit(repository: Repository) -> list[LiveLossStatus]:
        """Commit the action and return its status as a list."""
        return [await commit_live_halt_write(repository, act)]

    _run(commit)


def _may_reset(role: str) -> bool:
    """Ask for the owner-only permission of the stored role."""
    try:
        named = UserRole(role)
    except ValueError:
        return False
    return has_effective_permission(named, None, None, Permission.RESET_LIVE_HALT)


@live_loss_app.command("status")
def status() -> None:
    """Show anchor, equity, loss, limit, outage and pending funding of every live wallet."""

    async def read(repository: Repository) -> list[LiveLossStatus]:
        """Read the status without changing anything."""
        async with repository.session() as session:
            return await live_loss_status(session)

    _run(read)


@live_loss_app.command("seal")
def seal(wallet: _Wallet, reason: _Reason, operator: _Operator, settled: _Settled = False) -> None:
    """Seal the first anchor of the wallet's Kraken account.

    Check Kraken first. Pass --confirm-no-pending-withdrawals only if none remain.

    Args:
        wallet: Live wallet public id.
        reason: Reason recorded in the anchor and the audit.
        operator: Public id or username of an admin.
        settled: No pending withdrawals, as verified by the operator.
    """
    _change(seal_anchor, wallet, reason, operator, _ChangeOptions(settled=settled))


@live_loss_app.command("confirm-funding")
def confirm(
    wallet: _Wallet,
    reason: _Reason,
    operator: _Operator,
    anchor_id: _Anchor,
    ledger_id: Annotated[list[str], typer.Option(help="Kraken ledger ID, once per pending entry")],
) -> None:
    """Confirm funding by Kraken ledger ID. The accumulated loss stays.

    Args:
        wallet: Live wallet public id.
        reason: Reason recorded in the anchor and the audit.
        operator: Public id or username of an admin.
        anchor_id: Anchor id shown by the status.
        ledger_id: Reviewed pending Kraken ledger IDs.
    """
    reviewed = anchor_id.strip()
    action = partial(confirm_funding, ledger_ids=ledger_id, anchor_id=reviewed)

    async def audit(
        session: AsyncSession, request: LossAdminRequest, error: LiveHaltRequestError
    ) -> None:
        """Record why the operator could not confirm the requested IDs."""
        await audit_funding_refusal(session, request, ledger_id, reviewed, error)

    _change(action, wallet, reason, operator, _ChangeOptions(audit_refusal=audit))


@live_loss_app.command("reclassify-futures-results")
def reclassify_results(
    wallet: _Wallet,
    reason: Annotated[str, typer.Option(help="Reason recorded in the audit")],
    operator: _Operator,
    anchor_id: _Anchor,
    ledger_id: Annotated[
        list[str], typer.Option(help="Kraken ledger ID, once per reviewed result")
    ],
) -> None:
    """Correct the classification of reviewed Futures results while preserving the loss anchor.

    Args:
        wallet: Live wallet public id.
        reason: Reason recorded in the audit.
        operator: Public id or username of an admin.
        anchor_id: Anchor id shown by the status.
        ledger_id: Reviewed Kraken ledger IDs of Futures results.
    """
    action = partial(reclassify_futures_results, ledger_ids=ledger_id, anchor_id=anchor_id.strip())
    _change(action, wallet, reason, operator, _ChangeOptions())


@live_loss_app.command(
    "re-anchor",
    context_settings={
        "allow_extra_args": True,
        "ignore_unknown_options": True,
        "allow_interspersed_args": False,
        "help_option_names": [],
    },
)
def replace_anchor(ctx: typer.Context) -> None:
    """Replace the reviewed anchor after checking for pending withdrawals.

    Args:
        ctx: Operator, wallet, reviewed anchor, reason and both confirmations.
    """
    parser = RefusingParser(prog="snapper live-loss re-anchor", allow_abbrev=False)
    parser.add_argument("--wallet", required=True, help="Live wallet public id")
    parser.add_argument("--reason", required=True, help="Reason for granting a new budget")
    parser.add_argument("--operator", required=True, help="Public id or username of an admin")
    parser.add_argument("--anchor-id", required=True, help="Anchor id shown by the status")
    parser.add_argument("--confirm-new-budget", action="store_true", required=True)
    parser.add_argument(
        "--confirm-no-pending-withdrawals",
        action="store_true",
        required=True,
        help=_WITHDRAWAL_HELP,
    )
    try:
        args = parser.parse_args(ctx.args)
    except UsageError as error:
        refuse(f"refused: {error}")
    _change(
        partial(re_anchor, anchor_id=args.anchor_id.strip()),
        args.wallet,
        args.reason,
        args.operator,
        _ChangeOptions(settled=args.confirm_no_pending_withdrawals),
    )
