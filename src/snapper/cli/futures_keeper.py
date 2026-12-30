"""Steer the futures target keeper from the shell.

The loop runs in the futures executor. These commands store the request that it reads in its
next pass, and wait until its records show what became of it. The operator must resolve to an
active user whose role may reset the live halt, so AI, delegate and service principals are
refused.
"""

import asyncio
import json
from collections.abc import Awaitable
from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from typing import Annotated
from uuid import UUID

import typer
from pydantic import ValidationError

from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.requests import KEEPER_MODES
from snapper.application.futures_keeper.requests import KeeperDesk
from snapper.application.futures_keeper.requests import KeeperRequestError
from snapper.application.futures_keeper.requests import describe
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.services.settings import SettingsService
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.permissions import has_effective_permission
from snapper.auth.domain.roles import UserRole
from snapper.cli.operator_support import database_identity
from snapper.cli.operator_support import failure_text
from snapper.cli.operator_support import refuse
from snapper.cli.operator_support import resolve_active_user
from snapper.config.settings import get_bootstrap_settings
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.json_types import JsonObject
from snapper.data.futures_keeper_loss_store import KeeperLossResetRequest
from snapper.data.repository import Repository
from snapper.data.repository import dispose_repositories
from snapper.data.repository import get_repository

futures_keeper_app = typer.Typer(help="Futures target keeper of the Kraken Futures executor")

_Instrument = Annotated[str, typer.Option(help="BTC-USD-PERP or ETH-USD-PERP")]
_Mode = Annotated[str, typer.Option(help="dry_run or live")]
_Operator = Annotated[str, typer.Option(help="Public id or username of an admin")]
_Wallet = Annotated[UUID, typer.Option(help="Keeper wallet public UUID")]
_Reason = Annotated[str, typer.Option(help="Nonempty reason recorded in the reset audit")]
_ResetTargets = Annotated[
    list[str] | None,
    typer.Option(
        "--expected",
        "--expected-trip",
        "--accept-round",
        help="Trip timestamp or finished round ID from status. Repeat for multiple targets.",
    ),
]
_Side = Annotated[str, typer.Option(help="buy or sell")]
_Size = Annotated[str, typer.Option(help="Size in BTC or ETH. The plan can only lower it")]
_RealMoney = Annotated[
    bool,
    typer.Option("--confirm-real-money", help="Trade live. Without it the test is only played"),
]


def _clock() -> datetime:
    """Return the current time."""
    return datetime.now(UTC)


def _say(line: str) -> None:
    """Show progress apart from the result."""
    typer.echo(line, err=True)


def _run(work: Callable[[KeeperDesk], Awaitable[str]]) -> None:
    """Run one command against the configured database and print its result."""
    _run_as(None, lambda desk, _: work(desk))


def _run_as(operator: str | None, work: Callable[[KeeperDesk, str], Awaitable[str]]) -> None:
    """Run one command in the name of an administrator, who is not needed for reading."""

    async def execute() -> str:
        """Check the operator, do the work and close the pool afterwards."""
        bootstrap = get_bootstrap_settings()
        _say(f"Target database {database_identity(bootstrap.db_url)}")
        repository = get_repository(bootstrap.db_url)
        try:
            asked_by = "" if operator is None else await _authorize(repository, operator)
            settings = SettingsService(bootstrap.db_url, bootstrap.zmq_broker_xsub)
            tables = KeeperTables(repository, settings)
            return await work(KeeperDesk(tables, _clock, asyncio.sleep, _say), asked_by)
        finally:
            await dispose_repositories()

    try:
        result = asyncio.run(execute())
    except KeeperRequestError as error:
        refuse(str(error))
    except Exception as error:
        refuse(f"Could not complete the futures keeper command: {failure_text(error)}")
    typer.echo(result)


async def _authorize(repository: Repository, operator: str) -> str:
    """Return the public ID of an administrator, for the records."""
    async with repository.session() as session:
        user = await resolve_active_user(session, operator, lock=False)
    if user is None or not _may_steer(user.role):
        raise KeeperRequestError("The operator must be an active administrator")
    return user.public_id


def _may_steer(role: str) -> bool:
    """Ask for the owner-only permission of the stored role."""
    try:
        named = UserRole(role)
    except ValueError:
        return False
    return has_effective_permission(named, None, None, Permission.RESET_LIVE_HALT)


def _ask(
    operator: str,
    document: JsonObject,
    pass_on: Callable[[KeeperDesk, KeeperRequest], Awaitable[str]],
) -> None:
    """Check a request before anything is read, then pass it on in the operator's name."""
    request = _parse(document)

    async def work(desk: KeeperDesk, asked_by: str) -> str:
        """Put the resolved operator into the request."""
        return await pass_on(desk, request.model_copy(update={"asked_by": asked_by}))

    _run_as(operator.strip(), work)


def _parse(document: JsonObject) -> KeeperRequest:
    """Build a request, or refuse what the loop would not understand."""
    try:
        stamped = {**document, "asked_at": _clock().isoformat(), "asked_by": "operator"}
        return KeeperRequest.model_validate_json(json.dumps(stamped))
    except ValidationError as error:
        refuse(f"refused: {'; '.join(item['msg'] for item in error.errors())}")


@futures_keeper_app.command("status")
def status() -> None:
    """Show switch, targets, last request, open positions and results as JSON.

    Execution fees are estimated at 0.05% until Kraken's fill is stored.
    It reads only the database. What troubles the loop stands in the heartbeat of the
    futures executor.
    """

    async def read(desk: KeeperDesk) -> str:
        """Read everything without changing anything."""
        state = await desk.read()
        status = describe(state, _clock())
        status["loss_scopes"] = await desk.loss_status(state)
        return json.dumps(status, indent=2)

    _run(read)


@futures_keeper_app.command("flat")
def flat(instrument: _Instrument, mode: _Mode, operator: _Operator) -> None:
    """Close what the loop holds in one contract, and wait until it is closed.

    It also works while the switch is off. In the mode live it sends a closing order.

    Args:
        instrument: Canonical name of the contract.
        mode: The mode whose position ends.
        operator: Public id or username of an admin.
    """
    document: JsonObject = {"instrument": instrument, "mode": mode, "side": None, "size": None}
    _ask(operator, document, KeeperDesk.close)


@futures_keeper_app.command("reset-loss")
def reset_loss(
    wallet: _Wallet,
    mode: _Mode,
    operator: _Operator,
    reason: _Reason,
    expected: _ResetTargets = None,
) -> None:
    """Audit the active loss guard reset for one disabled keeper mode.

    The wallet must have no unresolved rounds in that mode.

    Args:
        wallet: Public UUID of the keeper wallet.
        mode: Keeper mode, either live or dry_run.
        operator: Public ID or username of an existing authorized administrator.
        reason: Nonempty explanation recorded in the audit.
        expected: Exact trip timestamp and optional finished-round IDs shown by status.
    """
    if mode not in KEEPER_MODES:
        refuse("refused: mode must be live or dry_run")
    audit_reason = reason.strip()
    if not audit_reason:
        refuse("refused: a nonempty reset reason is required")
    keeper_mode: KeeperMode = mode
    expected_trip, accept_rounds = _parse_reset_targets(expected or [])
    if expected_trip is None and not accept_rounds:
        refuse("refused: name the active trip or at least one unknown finished round")

    async def work(desk: KeeperDesk, asked_by: str) -> str:
        """Pass the canonical wallet and resolved operator to the keeper desk."""
        return await desk.reset_loss(
            str(wallet),
            keeper_mode,
            KeeperLossResetRequest(asked_by, audit_reason, expected_trip, accept_rounds),
        )

    _run_as(operator.strip(), work)


def _parse_reset_targets(values: list[str]) -> tuple[datetime | None, tuple[str, ...]]:
    """Parse one exact trip clock and the explicit round UUIDs to accept."""
    timestamp = None
    rounds: list[str] = []
    for value in values:
        try:
            rounds.append(str(UUID(value)))
            continue
        except ValueError:
            pass
        if timestamp is not None:
            refuse("refused: name only one expected trip")
        timestamp = _parse_expected_trip(value)
    return timestamp, tuple(rounds)


def _parse_expected_trip(value: str) -> datetime:
    """Parse an exact timestamp without accepting a clock with an unspecified zone."""
    try:
        timestamp = datetime.fromisoformat(value)
    except ValueError:
        refuse("refused: use the ISO timestamp or round ID from keeper status")
    if timestamp.utcoffset() is None:
        refuse("refused: the expected trip timestamp must include its timezone")
    return timestamp


@futures_keeper_app.command("test-target")
def test_target(
    instrument: _Instrument,
    side: _Side,
    size: _Size,
    operator: _Operator,
    real_money: _RealMoney = False,
) -> None:
    """Let the loop open one small position that ends after an hour.

    The command waits up to five and a half minutes. It says whether the test holds something,
    or why not, also if the strategy was faster.

    Args:
        instrument: Canonical name of the contract.
        side: Side of the position.
        size: Wanted size.
        operator: Public id or username of an admin.
        real_money: Send real orders. Otherwise the loop plays the test in ``dry_run``.
    """
    mode = "live" if real_money else "dry_run"
    document: JsonObject = {"instrument": instrument, "mode": mode, "side": side, "size": size}
    _ask(operator, document, KeeperDesk.start_test)
