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
from decimal import Decimal
from os import getenv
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
from snapper.core.futures_target_keeper import KEEPER_CONTRACTS
from snapper.core.futures_target_keeper import TAKER_FEE
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.json_types import JsonObject
from snapper.data.futures_keeper_loss_store import KeeperLossResetRequest
from snapper.data.futures_target_keeper_store import load_keeper_fee_round
from snapper.data.repository import Repository
from snapper.data.repository import dispose_repositories
from snapper.data.repository import get_repository
from snapper.infrastructure.exchanges.kraken_futures_keeper_history import KrakenHistoryEnvironment
from snapper.infrastructure.exchanges.kraken_futures_keeper_history import read_round_fee

futures_keeper_app = typer.Typer(help="Futures target keeper of the Kraken Futures executor")

_Instrument = Annotated[str, typer.Option(help="BTC-USD-PERP or ETH-USD-PERP")]
_Mode = Annotated[str, typer.Option(help="dry_run or live")]
_Operator = Annotated[str, typer.Option(help="Public id or username of an admin")]
_Wallet = Annotated[UUID, typer.Option(help="Keeper wallet public UUID")]
_Reason = Annotated[str, typer.Option(help="Nonempty reason recorded in the reset audit")]
_ExpectedTrip = Annotated[
    list[str] | None,
    typer.Option(
        "--expected",
        "--expected-trip",
        help="Exact active trip timestamp from status, including its timezone.",
    ),
]
_AcceptRounds = Annotated[
    list[UUID] | None,
    typer.Option("--accept-round", help="Finished round UUID from status. Repeat for each round."),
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


async def _round_fee_report(opening: KeeperOrder, environment: KrakenHistoryEnvironment) -> str:
    """Read the journal snapshot, release the DB session and compare fees."""
    repository = get_repository(get_bootstrap_settings().db_url)
    try:
        async with repository.session() as session:
            round_, account_digest = await load_keeper_fee_round(session, opening)
    finally:
        await dispose_repositories()
    if round_ is None or round_.finished_at is None:
        raise KeeperRequestError("No finished live keeper round matches that selection")
    value = sum((state.value_usd for state in (*round_.openings, *round_.closings)), Decimal(0))
    estimate = value * TAKER_FEE
    key = getenv("SNAPPER_KEEPER_HISTORY_API_KEY")
    secret = getenv("SNAPPER_KEEPER_HISTORY_API_SECRET")
    real = None
    if account_digest is None:
        status = "missing_account_binding"
    elif not key or not secret:
        status = "missing_history_credentials"
    else:
        real = await read_round_fee(round_, account_digest, environment, key, secret)
        status = "unknown" if real is None else "verified"
    return json.dumps(
        {
            "estimated_fee_usd": format(estimate, "f"),
            "real_fee_usd": None if real is None else format(real, "f"),
            "real_fee_status": status,
        },
        indent=2,
    )


@futures_keeper_app.command("round-fee")
def round_fee(
    wallet: _Wallet,
    instrument: _Instrument,
    day: Annotated[datetime, typer.Option(formats=["%Y-%m-%d"], help="Keeper trading day")],
    environment: Annotated[KrakenHistoryEnvironment, typer.Option(help="Kraken history host")],
    round_number: Annotated[
        int, typer.Option(min=0, help="0 for strategy, or manual round number")
    ] = 0,
) -> None:
    """Compare a finished live round's estimated fee with Kraken's verified USD fee.

    Args:
        wallet: Public UUID of the keeper wallet.
        instrument: Canonical keeper contract name.
        day: The round's trading day in the keeper plan's time zone.
        environment: Kraken production or demo environment.
        round_number: Zero for a strategy round or the number of a manual round.
    """
    if instrument not in KEEPER_CONTRACTS:
        refuse("refused: choose BTC-USD-PERP or ETH-USD-PERP")
    scope = KeeperScope(str(wallet), "live", instrument)
    opening = KeeperOrder(scope, day.date(), round_number, "open", 1)
    try:
        result = asyncio.run(_round_fee_report(opening, environment))
    except KeeperRequestError as error:
        refuse(str(error))
    except Exception as error:
        refuse(f"Could not read the futures keeper round fee: {failure_text(error)}")
    typer.echo(result)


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
    _expected_trip: _ExpectedTrip = None,
    accept_round: _AcceptRounds = None,
) -> None:
    """Audit the active loss guard reset for one disabled keeper mode.

    The wallet must have no unresolved rounds in that mode.

    Args:
        wallet: Public UUID of the keeper wallet.
        mode: Keeper mode, either live or dry_run.
        operator: Public ID or username of an existing authorized administrator.
        reason: Nonempty explanation recorded in the audit.
        _expected_trip: Exact active trip timestamp shown by status.
        accept_round: Finished-round UUIDs whose unknown P&L the operator accepts.
    """
    if mode not in KEEPER_MODES:
        refuse("refused: mode must be live or dry_run")
    audit_reason = reason.strip()
    if not audit_reason:
        refuse("refused: a nonempty reset reason is required")
    keeper_mode: KeeperMode = mode
    expected_trip = _parse_expected_trip(_expected_trip or [])
    accept_rounds = tuple(str(round_id) for round_id in accept_round or ())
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


def _parse_expected_trip(values: list[str]) -> datetime | None:
    """Parse an exact timestamp without accepting a clock with an unspecified zone."""
    if not values:
        return None
    if len(values) != 1:
        refuse("refused: name only one expected trip")
    try:
        timestamp = datetime.fromisoformat(values[0])
    except ValueError:
        refuse("refused: use the ISO timestamp from keeper status for --expected-trip")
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
