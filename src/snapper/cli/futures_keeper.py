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
from decimal import InvalidOperation
from typing import Annotated
from uuid import UUID

import typer
from pydantic import ValidationError

from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.fees import describe_round_fee
from snapper.application.futures_keeper.requests import KEEPER_MODES
from snapper.application.futures_keeper.requests import KeeperDesk
from snapper.application.futures_keeper.requests import KeeperRequestError
from snapper.application.futures_keeper.requests import describe
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.services.settings import SettingsService
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.permissions import has_effective_permission
from snapper.auth.domain.roles import UserRole
from snapper.cli.operator_support import RefusingParser
from snapper.cli.operator_support import UsageError
from snapper.cli.operator_support import database_identity
from snapper.cli.operator_support import failure_text
from snapper.cli.operator_support import refuse
from snapper.cli.operator_support import resolve_active_user
from snapper.config.settings import get_bootstrap_settings
from snapper.core.futures_keeper_requests import KeeperRequestValidationError
from snapper.core.futures_keeper_requests import normalize_idempotency_key
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperScope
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
_IdempotencyKey = Annotated[
    str | None,
    typer.Option("--idempotency-key", help="Stable key so retries return the same live request"),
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


async def _round_fee_report(opening: KeeperOrder) -> str:
    """Compare fees from the journal and the wallet's Kraken history."""
    bootstrap = get_bootstrap_settings()
    repository = get_repository(bootstrap.db_url)
    try:
        settings = SettingsService(bootstrap.db_url, bootstrap.zmq_broker_xsub)
        return json.dumps(await describe_round_fee(repository, settings, opening), indent=2)
    finally:
        await dispose_repositories()


@futures_keeper_app.command("round-fee")
def round_fee(
    wallet: _Wallet,
    instrument: _Instrument,
    day: Annotated[datetime, typer.Option(formats=["%Y-%m-%d"], help="Keeper trading day")],
    round_number: Annotated[
        int, typer.Option(min=0, help="0 for strategy, or manual round number")
    ] = 0,
) -> None:
    """Compare a finished live round's estimated fee with Kraken's verified USD fee.

    Args:
        wallet: Public UUID of the keeper wallet.
        instrument: Canonical keeper contract name.
        day: The round's trading day in the keeper plan's time zone.
        round_number: Zero for a strategy round or the number of a manual round.
    """
    scope = KeeperScope(str(wallet), "live", instrument)
    opening = KeeperOrder(scope, day.date(), round_number, "open", 1)
    try:
        result = asyncio.run(_round_fee_report(opening))
    except KeeperRequestError as error:
        refuse(str(error))
    except Exception as error:
        refuse(f"Could not read the futures keeper round fee: {failure_text(error)}")
    typer.echo(result)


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


def _parse_idempotency_key(raw: str | None) -> str | None:
    """Validate an optional caller idempotency key before touching the database."""
    if raw is None:
        return None
    try:
        return normalize_idempotency_key(raw)
    except KeeperRequestValidationError as error:
        refuse(f"refused: {error}")


def _parse_reference_price(raw: str | None) -> Decimal | None:
    """Parse an optional positive finite USD reference price before touching the database."""
    if raw is None:
        return None
    try:
        value = Decimal(raw)
    except InvalidOperation:
        refuse("refused: reference price must be a valid decimal")
    if not value.is_finite() or value <= 0:
        refuse("refused: reference price must be finite and greater than 0")
    return value


@futures_keeper_app.command("flat")
def flat(
    instrument: _Instrument,
    mode: _Mode,
    operator: _Operator,
    idempotency_key: _IdempotencyKey = None,
) -> None:
    """Close what the loop holds in one contract, and wait until it is closed.

    It also works while the switch is off. In the mode live it sends a closing order.

    Args:
        instrument: Canonical name of the contract.
        mode: The mode whose position ends.
        operator: Public id or username of an admin.
        idempotency_key: Optional stable key for durable live close retries.
    """
    parsed_key = _parse_idempotency_key(idempotency_key)
    document: JsonObject = {"instrument": instrument, "mode": mode, "side": None, "size": None}
    if parsed_key is None:
        _ask(operator, document, KeeperDesk.close)
        return
    _ask(
        operator,
        document,
        lambda desk, request: desk.close(request, idempotency_key=parsed_key),
    )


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


@futures_keeper_app.command(
    "test-target",
    context_settings={
        "allow_extra_args": True,
        "ignore_unknown_options": True,
        "allow_interspersed_args": False,
        "help_option_names": [],
    },
)
def test_target(ctx: typer.Context) -> None:
    """Let the loop open one small position that ends after an hour.

    The command waits up to five and a half minutes. It says whether the test holds something,
    or why not, also if the strategy was faster.

    Args:
        ctx: Contract, side, size, operator, and optional live confirmation,
            idempotency key, and USD reference price.
    """
    parser = RefusingParser(prog="snapper futures-keeper test-target", allow_abbrev=False)
    parser.add_argument("--instrument", required=True, help="BTC-USD-PERP or ETH-USD-PERP")
    parser.add_argument("--side", required=True, help="buy or sell")
    parser.add_argument("--size", required=True, help="Size in BTC or ETH")
    parser.add_argument("--operator", required=True, help="Public id or username of an admin")
    parser.add_argument("--confirm-real-money", action="store_true", default=False)
    parser.add_argument("--idempotency-key", default=None)
    parser.add_argument("--reference-price", default=None)
    try:
        args = parser.parse_args(ctx.args)
    except UsageError as error:
        refuse(f"refused: {error}")
    parsed_key = _parse_idempotency_key(args.idempotency_key)
    parsed_price = _parse_reference_price(args.reference_price)
    mode = "live" if args.confirm_real_money else "dry_run"
    document: JsonObject = {
        "instrument": args.instrument,
        "mode": mode,
        "side": args.side,
        "size": args.size,
    }
    if parsed_key is None and parsed_price is None:
        _ask(args.operator, document, KeeperDesk.start_test)
        return
    _ask(
        args.operator,
        document,
        lambda desk, request: desk.start_test(
            request, idempotency_key=parsed_key, reference_price=parsed_price
        ),
    )
