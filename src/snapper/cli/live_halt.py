"""Stop live trading from the operator shell and report the cancel sweep."""

import asyncio
from typing import Annotated

import typer

from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import LiveHaltRequestError
from snapper.application.trade.live_halt_protection import HaltProtection
from snapper.application.trade.live_halt_protection import IncompleteHaltProtection
from snapper.application.trade.live_halt_sweep import LiveHaltSweepReport
from snapper.application.trade.live_halt_sweep import stop_live_trading as commit_stop
from snapper.cli.operator_support import database_identity
from snapper.cli.operator_support import refuse
from snapper.config.settings import get_bootstrap_settings
from snapper.data.repository import dispose_repositories
from snapper.data.repository import get_repository


async def _stop(reason: str, operator: str) -> LiveHaltSweepReport:
    """Commit the latch and its cancel sweep against the configured database."""
    db_url = get_bootstrap_settings().db_url
    typer.echo(f"Target database {database_identity(db_url)}")
    try:
        return await commit_stop(
            get_repository(db_url), reason, LiveHaltActor("operator", operator, "cli")
        )
    finally:
        await dispose_repositories()


def _show_protection(protection: HaltProtection) -> None:
    """Print confirmed cancels and open position projections from the stop."""
    if isinstance(protection, IncompleteHaltProtection):
        typer.echo("Some details could not be read. The stop itself is set.")
    typer.echo(f"Protective cancel outcomes: {protection.protective_cancels_state}")
    for order in protection.cancelled_protective_orders or ():
        modifier = " reduce-only" if order.reduce_only else ""
        typer.echo(
            f"Cancelled protection: {order.exchange} {order.instrument} "
            f"{order.order_type}{modifier} ({order.client_order_id or order.exchange_order_id})"
        )
    if protection.open_positions is None:
        typer.echo("Open positions: unknown")
    elif not protection.open_positions:
        typer.echo("Open positions: none")
    for position in protection.open_positions or ():
        typer.echo(
            f"Open position: {position.wallet_public_id} {position.instrument} "
            f"{position.side} {position.quantity:g}"
        )


def stop_live_trading(
    reason: Annotated[str, typer.Option(help="Reason recorded in the halt audit")],
    operator: Annotated[str, typer.Option(help="Operator name recorded in the audit")],
) -> None:
    """Latch live trading and request cancels for all currently working live orders.

    Exits with an error when the stop did not commit, or when an order still
    has no accepted cancel. A cancel that is in flight is reported as pending
    and is not an error. The running trader repeats the sweep in every case.

    Args:
        reason: Audit reason for the stop request.
        operator: Operator name recorded in the audit.
    """
    try:
        report = asyncio.run(_stop(reason, operator))
    except LiveHaltRequestError as exc:
        refuse(f"{exc.code}: {exc}")
    except Exception as exc:
        refuse(f"Could not commit live halt: {type(exc).__name__}")
    typer.echo(f"Live halt latched (episode {report.state.episode_id})")
    for result in report.results:
        typer.echo(f"{result.exchange} {result.client_order_id}: {result.outcome}")
    _show_protection(report.protection)
    if report.sweep_error:
        refuse(f"Live trading is stopped, but the cancel sweep failed: {report.sweep_error}")
    if report.failed:
        refuse("Live trading is stopped, but some working orders have no accepted cancel")
