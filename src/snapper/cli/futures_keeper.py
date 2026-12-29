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
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from decimal import InvalidOperation
from typing import Annotated

import typer
from pydantic import ValidationError

from snapper.application.futures_keeper.database import KeeperTables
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
from snapper.core.json_types import JsonObject
from snapper.data.repository import Repository
from snapper.data.repository import dispose_repositories
from snapper.data.repository import get_repository

futures_keeper_app = typer.Typer(help="Futures target keeper of the Kraken Futures executor")

_Instrument = Annotated[str, typer.Option(help="BTC-USD-PERP or ETH-USD-PERP")]
_Mode = Annotated[str, typer.Option(help="dry_run or live")]
_Operator = Annotated[str, typer.Option(help="Public id or username of an admin")]
_Side = Annotated[str, typer.Option(help="buy or sell")]
_Size = Annotated[str, typer.Option(help="Size in BTC or ETH. The plan can only lower it")]
_RealMoney = Annotated[
    bool,
    typer.Option("--confirm-real-money", help="Trade live. Without it the test is only played"),
]
_Wallet = Annotated[
    str | None,
    typer.Option(help="Local wallet UUID (required when multiple live futures wallets exist)"),
]
_ReferencePrice = Annotated[
    str | None,
    typer.Option(help="Positive USD reference price verifying the 25 USD cap for a live test"),
]
_RequestId = Annotated[
    str | None,
    typer.Option(help="Originating manual open request UUID to close in live mode"),
]
_IdempotencyKey = Annotated[
    str | None,
    typer.Option(help="Optional caller idempotency key for live durable request retries"),
]
_ClientOrderId = Annotated[
    str,
    typer.Option(help="Client order UUID of an unanswered legacy unbounded closing order"),
]
_EvidenceNote = Annotated[
    str,
    typer.Option(help="Short audit note describing the operator's Kraken check"),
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

    It reads only the database. What troubles the loop stands in the heartbeat of the
    futures executor.
    """

    async def read(desk: KeeperDesk) -> str:
        """Read everything without changing anything."""
        return json.dumps(describe(await desk.read(), _clock()), indent=2)

    _run(read)


@dataclass(slots=True)
class _LiveCliOptions:
    """Shared optional durable live request parameters supplied on the command group."""

    wallet: str | None = None
    reference_price: Decimal | None = None
    idempotency_key: str | None = None


_CLI_OPTIONS = _LiveCliOptions()


def _parse_reference_price(raw: str | None) -> Decimal | None:
    """Parse an optional positive finite reference price, refusing malformed text early."""
    if raw is None:
        return None
    try:
        value = Decimal(raw)
    except InvalidOperation:
        refuse("refused: reference_price must be a valid decimal")
    if not value.is_finite() or value <= 0:
        refuse("refused: reference_price must be positive and finite")
    return value


@futures_keeper_app.callback()
def configure(
    wallet: _Wallet = None,
    reference_price: _ReferencePrice = None,
    idempotency_key: _IdempotencyKey = None,
) -> None:
    """Configure optional durable live request parameters for subcommands.

    Args:
        wallet: Optional local wallet UUID for live mode.
        reference_price: Positive USD reference price verifying the 25 USD cap.
        idempotency_key: Optional caller idempotency key for live retries.
    """
    _CLI_OPTIONS.wallet = wallet
    _CLI_OPTIONS.reference_price = _parse_reference_price(reference_price)
    _CLI_OPTIONS.idempotency_key = idempotency_key


@futures_keeper_app.command("flat")
def flat(
    instrument: _Instrument,
    mode: _Mode,
    operator: _Operator,
    request_id: _RequestId = None,
) -> None:
    """Close what the loop holds in one contract, and wait until it is closed.

    It also works while the switch is off. In live mode it enqueues a scoped child close
    against the originating manual open handle and sends a reduce-only closing order.

    Args:
        instrument: Canonical name of the contract.
        mode: The mode whose position ends.
        operator: Public id or username of an admin.
        request_id: Optional originating manual open request UUID for live mode.
    """
    document: JsonObject = {"instrument": instrument, "mode": mode, "side": None, "size": None}
    wallet = _CLI_OPTIONS.wallet
    idempotency_key = _CLI_OPTIONS.idempotency_key

    async def pass_on(desk: KeeperDesk, request: KeeperRequest) -> str:
        """Delegate to KeeperDesk.close with optional durable live parameters."""
        if wallet is None and request_id is None and idempotency_key is None:
            return await desk.close(request)
        return await desk.close(
            request,
            wallet_public_id=wallet,
            request_id=request_id,
            idempotency_key=idempotency_key,
        )

    _ask(operator, document, pass_on)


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
    wallet = _CLI_OPTIONS.wallet
    parsed_price = _CLI_OPTIONS.reference_price
    idempotency_key = _CLI_OPTIONS.idempotency_key
    document: JsonObject = {"instrument": instrument, "mode": mode, "side": side, "size": size}

    async def pass_on(desk: KeeperDesk, request: KeeperRequest) -> str:
        """Delegate to KeeperDesk.start_test with optional durable live parameters."""
        if wallet is None and parsed_price is None and idempotency_key is None:
            return await desk.start_test(request)
        return await desk.start_test(
            request,
            wallet_public_id=wallet,
            reference_price=parsed_price,
            idempotency_key=idempotency_key,
        )

    _ask(operator, document, pass_on)


@futures_keeper_app.command("settle-legacy-close")
def settle_legacy_close(
    client_order_id: _ClientOrderId,
    operator: _Operator,
    evidence_note: _EvidenceNote,
) -> None:
    """Authoritatively settle one unanswered legacy closing order verified absent at Kraken.

    Use only for pre-cutover unbounded closing orders (without a persisted ``processBefore``
    deadline) after live Kraken checks confirm absence across ``orders/status``,
    ``openorders``, and ``fills``.

    Args:
        client_order_id: Client order UUID of the legacy closing ``SENT`` record.
        operator: Public id or username of an admin.
        evidence_note: Short non-empty audit note recorded on the ``EXPIRED`` row.
    """
    wallet = _CLI_OPTIONS.wallet

    async def work(desk: KeeperDesk, asked_by: str) -> str:
        """Delegate authoritative legacy close settlement to KeeperDesk."""
        return await desk.settle_legacy_close(
            client_order_id, asked_by, evidence_note, wallet_public_id=wallet
        )

    _run_as(operator, work)
