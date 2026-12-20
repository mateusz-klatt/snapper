"""``snapper order-resolution-reset`` - release unresolved order guards by owner decision.

The engine refuses new exposure on a live wallet and instrument while any of
their orders is unresolved: not terminal at the venue, booked short of the
venue's cumulative fill, or held. A guard is normally released by that proof.
This command is for the rest: the owner has checked the venue and answers for
the position being right.

With ``--client-order-id`` one guard is released, otherwise every open guard
of the wallet and instrument. The operator must resolve to an active user
whose role has the admin-only ``configure:system`` permission. The release
facts and their ``control`` audit row (``transport=cli``,
``message_type=order-resolution-reset``) commit in one transaction.
``--dry-run`` lists what would be released and commits nothing. A running
coordinator picks the release up on its next sweep, within 15 seconds.
"""

import asyncio
import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime

import typer
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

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
from snapper.config.settings import get_bootstrap_settings
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.data.models import Control
from snapper.data.models import User
from snapper.data.order_locks import begin_serialised
from snapper.data.order_locks import lock_orders
from snapper.data.order_locks import lock_wallet_fence
from snapper.data.order_resolution_store import OpenGuard
from snapper.data.order_resolution_store import list_open_guards
from snapper.data.order_resolution_store import release_by_owner
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import dispose_repositories
from snapper.messaging.infrastructure.publisher import SequenceTracker

_COMMAND = "order-resolution-reset"


class ResetRefusedError(ValueError):
    """The reset cannot be performed as requested."""


@dataclass(frozen=True, slots=True)
class _Request:
    """One validated invocation."""

    wallet_id: str
    exchange: str
    instrument: str
    client_id: str | None
    operator: str
    reason: str
    dry_run: bool


def _may_configure_system(user: User) -> bool:
    """Project the stored role to effective permissions and ask for system configuration."""
    try:
        named_set = UserRole(user.role)
    except ValueError:
        return False
    return has_effective_permission(named_set, None, None, Permission.CONFIGURE_SYSTEM)


async def _require_operator(session: AsyncSession, request: _Request) -> User:
    """Resolve the operator and refuse every role without system configuration rights."""
    user = await resolve_active_user(session, request.operator, lock=False)
    if user is None:
        raise ResetRefusedError("unknown operator")
    if not _may_configure_system(user):
        raise ResetRefusedError("the operator must be an administrator")
    return user


def _audit_row(audit: JsonObject) -> Control:
    """Build the ``control`` audit row committed with the release."""
    tracker = SequenceTracker()
    return Control(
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


async def _matching_guards(session: AsyncSession, request: _Request) -> list[OpenGuard]:
    """Read the open guards the request names."""
    guards = await list_open_guards(
        session,
        wallet_public_id=request.wallet_id,
        exchange=request.exchange,
        instrument=request.instrument,
    )
    if request.client_id is not None:
        guards = [guard for guard in guards if guard.key.client_order_id == request.client_id]
    return guards


async def _reset(repository: SQLAlchemyRepository, request: _Request) -> JsonObject:
    """Release and audit in one transaction, or roll the same work back for a dry run.

    The release takes the order lock of every guard it releases, in the
    documented order (:mod:`snapper.data.order_locks`), then re-reads the
    guards, so it never releases on evidence a concurrent proof, hold or
    terminal write changed.
    """
    dialect = repository.dialect_name
    async with repository.session() as session:
        await begin_serialised(session, dialect)
        operator = await _require_operator(session, request)
        await lock_wallet_fence(session, dialect, request.wallet_id)
        candidates = await _matching_guards(session, request)
        await lock_orders(
            session,
            dialect,
            request.wallet_id,
            [guard.key.client_order_id for guard in candidates],
        )
        guards = await _matching_guards(session, request)
        if not guards:
            raise ResetRefusedError("no unresolved order guard matches")
        orders: list[JsonValue] = [
            {
                "client_order_id": guard.key.client_order_id,
                "side": guard.side,
                "quantity": guard.quantity,
                "booked": guard.booked,
                "hold": guard.hold_kind,
                "opened_at": guard.opened_at.isoformat(),
            }
            for guard in guards
        ]
        audit: JsonObject = {
            "operator_public_id": operator.public_id,
            "operator": operator.username,
            "wallet_public_id": request.wallet_id,
            "exchange": request.exchange,
            "instrument": request.instrument,
            "reason": request.reason,
            "orders": orders,
        }
        if request.dry_run:
            await session.rollback()
            return audit
        await release_by_owner(
            session, guards, (operator.username, request.reason), datetime.now(UTC)
        )
        session.add(_audit_row(audit))
        await session.commit()
        return audit


async def _execute(request: _Request) -> None:
    """Run one invocation and print what was released."""
    try:
        db_url = get_bootstrap_settings().db_url
        try:
            audit = await _reset(configured_repository(db_url), request)
        finally:
            await dispose_repositories()
    except ResetRefusedError as error:
        refuse(f"refused: {error}")
    except IntegrityError:
        refuse("refused: a guard was released concurrently; run the command again")
    except Exception as error:
        refuse(f"refused: the guards could not be read: {failure_text(error)}")
    typer.echo(f"action={'dry-run' if request.dry_run else 'released'}")
    typer.echo(json.dumps(audit, sort_keys=True))
    typer.echo(f"target database: {database_identity(db_url)}")


def _request(argv: Sequence[str]) -> _Request:
    """Parse and validate the options, or refuse."""
    parser = RefusingParser(
        prog="snapper order-resolution-reset",
        description="Release unresolved order guards of one live wallet and instrument.",
        allow_abbrev=False,
    )
    parser.add_argument("--wallet", required=True, help="Live wallet public id")
    parser.add_argument("--exchange", required=True, help="Exchange of the guarded orders")
    parser.add_argument("--instrument", required=True, help="Instrument of the guarded orders")
    parser.add_argument("--client-order-id", default=None, help="Release only this order")
    parser.add_argument("--operator", required=True, help="Public id or username of an admin")
    parser.add_argument("--reason", required=True, help="Why the position is known to be right")
    parser.add_argument("--dry-run", action="store_true", help="List and write nothing")
    try:
        given = parser.parse_args(argv)
    except UsageError as error:
        refuse(f"refused: {error}")
    wallet_id = parse_public_id(str(given.wallet).strip())
    if wallet_id is None:
        refuse("refused: --wallet must be a public id")
    values = [
        str(text).strip()
        for text in (given.exchange, given.instrument, given.operator, given.reason)
    ]
    if not all(values):
        refuse("refused: --exchange, --instrument, --operator and --reason must not be blank")
    client_id = None if given.client_order_id is None else str(given.client_order_id).strip()
    if client_id == "":
        refuse("refused: --client-order-id must not be blank")
    return _Request(wallet_id, values[0], values[1], client_id, values[2], values[3], given.dry_run)


def order_resolution_reset(ctx: typer.Context) -> None:
    """Release unresolved order guards of one live wallet and instrument.

    Options, read by this command's own parser (``--help`` lists them):
    ``--wallet``, ``--exchange``, ``--instrument``, ``--client-order-id``,
    ``--operator``, ``--reason`` and ``--dry-run``.

    Args:
        ctx: Context whose extra arguments are the command's options.

    Raises:
        typer.Exit: Refusals and failures exit 1.
    """
    asyncio.run(_execute(_request(ctx.args)))
