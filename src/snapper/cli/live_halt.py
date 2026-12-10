"""Stop live trading and report the wallet-wide cancel sweep."""

import asyncio
from functools import partial
from typing import Annotated

import typer

from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import LiveHaltRequestError
from snapper.application.trade.live_halt import LiveHaltSweepReport
from snapper.application.trade.live_halt import commit_live_halt_write
from snapper.application.trade.live_halt import latch_live_halt
from snapper.cli.operator_support import database_identity
from snapper.cli.operator_support import refuse
from snapper.config.settings import get_bootstrap_settings
from snapper.data.repository import dispose_repositories
from snapper.data.repository import get_repository


async def _stop(reason: str, operator: str) -> LiveHaltSweepReport:
    """Commit the latch and cancel requests against the configured database."""
    db_url = get_bootstrap_settings().db_url
    typer.echo(f"Target database {database_identity(db_url)}")
    actor = LiveHaltActor("operator", operator, "cli")
    try:
        return await commit_live_halt_write(
            get_repository(db_url), partial(latch_live_halt, reason=reason, actor=actor)
        )
    finally:
        await dispose_repositories()


def stop_live_trading(
    reason: Annotated[str, typer.Option(help="Reason recorded in the halt audit")],
    operator: Annotated[str, typer.Option(help="Operator name recorded in the audit")],
) -> None:
    """Latch live trading and request cancels for all currently working live orders.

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
    typer.echo(f"Live halt latched ({report.state.latch_public_id})")
    for result in report.results:
        typer.echo(f"{result.exchange} {result.client_order_id}: {result.outcome}")
    if report.sweep_error:
        refuse(f"Cancel sweep failed: {report.sweep_error}")
    if report.failed:
        refuse("Some working live orders still require cancellation")
