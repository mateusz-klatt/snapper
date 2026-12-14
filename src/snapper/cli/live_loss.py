"""Seal, confirm, re-anchor and show the automatic live loss halt from the shell.

The actions are the REST ones and write the same audit rows, with
``transport=cli``. The operator must resolve to an active user whose role may
reset the live halt, so AI, delegate and service principals are refused.
"""

import asyncio
import json
from collections.abc import Awaitable
from collections.abc import Callable
from dataclasses import asdict
from decimal import Decimal
from decimal import InvalidOperation
from functools import partial
from typing import Annotated

import typer
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import LiveHaltRequestError
from snapper.application.trade.live_halt import commit_live_halt_write
from snapper.application.trade.live_halt import reserve_live_halt_write
from snapper.application.trade.live_loss_admin import LiveLossStatus
from snapper.application.trade.live_loss_admin import LossAdminRequest
from snapper.application.trade.live_loss_admin import confirm_funding
from snapper.application.trade.live_loss_admin import live_loss_status
from snapper.application.trade.live_loss_admin import re_anchor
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
    action: _Action, wallet: str, reason: str, operator: str, *, settled: bool = False
) -> None:
    """Authorize the operator and commit one action in the same transaction."""
    wallet_id = parse_public_id(wallet.strip())
    if wallet_id is None:
        refuse("refused: --wallet must be a public id")

    async def act(session: AsyncSession) -> LiveLossStatus:
        """Resolve the operator under the writer lock, then act."""
        await reserve_live_halt_write(session)
        user = await resolve_active_user(session, operator.strip(), lock=True)
        if user is None or not _may_reset(user.role):
            raise LiveHaltRequestError(
                "live_loss_human_only", "The operator must be an active administrator"
            )
        actor = LiveHaltActor("operator", user.public_id, "cli")
        return await action(session, LossAdminRequest(wallet_id, reason, actor, settled))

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


def _amounts(values: list[str]) -> dict[str, Decimal]:
    """Parse ``LEDGER_ID=EUR`` options."""
    amounts: dict[str, Decimal] = {}
    for value in values:
        ledger_id, _, text = value.partition("=")
        try:
            amount = Decimal(text.strip())
        except InvalidOperation:
            refuse(f"refused: {value!r} is not LEDGER_ID=EUR")
        if not ledger_id or ledger_id in amounts:
            refuse(f"refused: {value!r} does not name one ledger entry once")
        amounts[ledger_id] = amount
    return amounts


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
    _change(seal_anchor, wallet, reason, operator, settled=settled)


@live_loss_app.command("confirm-funding")
def confirm(
    wallet: _Wallet,
    reason: _Reason,
    operator: _Operator,
    anchor_id: _Anchor,
    amount: Annotated[
        list[str], typer.Option(help="LEDGER_ID=EUR, signed, once per pending entry")
    ],
) -> None:
    """Confirm the EUR value of pending ledger entries. The accumulated loss stays.

    Args:
        wallet: Live wallet public id.
        reason: Reason recorded in the anchor and the audit.
        operator: Public id or username of an admin.
        anchor_id: Anchor id shown by the status.
        amount: Signed EUR amount per ledger entry.
    """
    action = partial(confirm_funding, amounts=_amounts(amount), anchor_id=anchor_id.strip())
    _change(action, wallet, reason, operator)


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
        settled=args.confirm_no_pending_withdrawals,
    )
