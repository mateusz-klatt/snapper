"""``snapper caps-set`` — set one human user's active trading caps.

The command merges the flags the operator passed onto the active
``user_trading_caps`` row (or onto an empty row when none exists), then
closes that version and inserts the successor in the same transaction.
Omitted flags keep the active value. A new row is unbounded on every
omitted axis.

``max_cancels_per_minute`` is not a submit cap. The merged row must still
have one of ``max_order_quantity_per_instrument``, ``max_open_orders``, or
``max_daily_notional_usd`` set, matching the live submit-cap rule. Delegate,
reviewer, and researcher principals are refused: those accounts are
provisioned on their own path.

``--dry-run`` prints the old-to-new diff and commits nothing. A real write
also inserts one ``control`` audit row (``transport=cli``,
``message_type=caps-set``) carrying the operator name, the user, and the
old and new caps. Output identifies the user by public id and displays the cap diff.
"""

import argparse
import asyncio
import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import ROUND_HALF_UP
from decimal import Decimal
from decimal import InvalidOperation
from typing import Final
from typing import NoReturn
from uuid import UUID

import typer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.auth.domain.roles import UserRole
from snapper.cli.operator_support import database_identity
from snapper.cli.operator_support import failure_text
from snapper.cli.operator_support import refuse
from snapper.config.settings import get_bootstrap_settings
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.data.models import Control
from snapper.data.models import Instrument
from snapper.data.models import User
from snapper.data.models import UserTradingCaps
from snapper.data.models import is_open_ended_version
from snapper.data.plan_settlement_reads import filter_open_versions
from snapper.data.repository import Repository
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import close_and_insert
from snapper.data.repository import dispose_repositories
from snapper.data.repository import get_repository
from snapper.data.repository import where_active
from snapper.messaging.infrastructure.publisher import SequenceTracker

CAPS_SET_CONTEXT: Final[dict[str, object]] = {
    "allow_extra_args": True,
    "ignore_unknown_options": True,
    "help_option_names": [],
}
"""Click settings that hand every argument, including ``--help``, to argparse."""

_CENT: Final[Decimal] = Decimal("0.01")
"""Stored precision of ``max_daily_notional_usd``."""

_CAP_FIELDS: Final[tuple[str, ...]] = (
    "max_order_quantity_per_instrument",
    "max_open_orders",
    "max_daily_notional_usd",
    "max_cancels_per_minute",
)
"""Stable diff order for the four cap axes."""

_HUMAN_ROLES: Final[frozenset[str]] = frozenset(
    {
        UserRole.ADMIN.value,
        UserRole.AUDITOR.value,
        UserRole.OPERATOR.value,
        UserRole.VIEWER.value,
    }
)
"""Roles this command may edit. AI principals keep their own provisioning path."""

_SUBMIT_CAP_REQUIRED: Final[str] = (
    "refused: at least one of --max-order-qty, --max-open-orders, or "
    "--max-daily-notional-usd must be set"
)
"""Refusal when the merged row would not satisfy the live submit-cap rule."""


class CapsSetRefusalError(Exception):
    """The command will not change caps.

    Attributes:
        message: Operator-facing refusal. It contains no secret.
    """

    def __init__(self, message: str) -> None:
        """Store the refusal.

        Args:
            message: Operator-facing refusal.
        """
        super().__init__(message)
        self.message = message


class _RefusingParser(argparse.ArgumentParser):
    """Raise on a usage error instead of exiting, so the command can refuse."""

    def error(self, message: str) -> NoReturn:
        """Report a usage error to the caller.

        Args:
            message: Parser's description of the error.

        Raises:
            typer.Exit: Always, without echoing the raw arguments.
        """
        refuse("refused: invalid arguments; see snapper caps-set --help")


class _Arguments(argparse.Namespace):
    """Parsed flags, before value checks.

    Attributes:
        user: Raw ``--user`` text.
        operator: Raw ``--operator`` text.
        max_open_orders: Parsed count, or None when the flag was omitted.
        max_daily_notional_usd: Raw notional text, or None when omitted.
        max_order_qty: Raw ``INSTRUMENT_PUBLIC_ID=QTY`` flags, or None when omitted.
        max_cancels_per_minute: Parsed count, or None when the flag was omitted.
        dry_run: Whether ``--dry-run`` was passed.
    """

    user: str
    operator: str
    max_open_orders: int | None
    max_daily_notional_usd: str | None
    max_order_qty: list[str] | None
    max_cancels_per_minute: int | None
    dry_run: bool


@dataclass(frozen=True, slots=True)
class _Caps:
    """One complete caps version.

    Attributes:
        quantity: Instrument caps, a legacy scalar cap, or None.
        max_open_orders: In-flight submit cap, or None when unbounded.
        max_daily_notional_usd: Rolling 24h USD notional cap, or None.
        max_cancels_per_minute: Sliding one-minute cancel cap, or None.
    """

    quantity: JsonValue
    max_open_orders: int | None
    max_daily_notional_usd: Decimal | None
    max_cancels_per_minute: int | None


@dataclass(frozen=True, slots=True)
class _Request:
    """One validated invocation, before the database is opened.

    Attributes:
        user: Public id or username, stripped.
        operator: Operator name recorded on the audit row, stripped.
        provided: Flags that replace the corresponding active values.
        dry_run: When True, print the diff and commit nothing.
    """

    user: str
    operator: str
    provided: _Caps
    dry_run: bool


@dataclass(frozen=True, slots=True)
class _Report:
    """What the command prints, and what the audit row stores.

    Attributes:
        user_public_id: Active user's public id.
        username: Active user's username.
        operator: Operator name from the invocation.
        action: ``dry-run``, ``created``, or ``replaced``.
        lines: Old-to-new lines, one per cap axis.
        old: Previous caps, or None when no active row existed.
        new: Caps that would be, or were, inserted.
    """

    user_public_id: str
    username: str
    operator: str
    action: str
    lines: tuple[str, ...]
    old: JsonValue
    new: JsonObject


def _parser() -> argparse.ArgumentParser:
    """Declare the command's options.

    Returns:
        The parser. ``--help`` exits through argparse.
    """
    parser = _RefusingParser(
        prog="snapper caps-set",
        description=(
            "Set a human user's trading caps. Omitted flags keep the active value. "
            "At least one submit cap must remain set. --dry-run prints the diff and "
            "writes nothing."
        ),
        allow_abbrev=False,
    )
    parser.add_argument("--user", required=True, help="User public id or username")
    parser.add_argument("--operator", required=True, help="Operator name recorded on the audit")
    parser.add_argument("--max-open-orders", type=int, help="In-flight submit cap")
    parser.add_argument("--max-daily-notional-usd", help="Rolling 24h USD notional cap")
    parser.add_argument(
        "--max-order-qty",
        action="append",
        help="INSTRUMENT_PUBLIC_ID=QTY; repeats replace the whole quantity map",
    )
    parser.add_argument("--max-cancels-per-minute", type=int, help="Sliding one-minute cancel cap")
    parser.add_argument("--dry-run", action="store_true", help="Print the diff and write nothing")
    return parser


def _arguments(argv: Sequence[str]) -> _Arguments:
    """Parse the command options without exposing invalid argument text."""
    arguments = _Arguments()
    _parser().parse_args(argv, namespace=arguments)
    return arguments


def _public_id(text: str) -> str | None:
    """Return a canonical UUID for a public-id lookup."""
    try:
        return str(UUID(text))
    except ValueError:
        return None


def _positive_decimal(text: str, flag: str) -> Decimal:
    """Parse one positive finite decimal.

    Args:
        text: Operator-supplied decimal text.
        flag: Flag name used in the refusal.

    Returns:
        The parsed decimal.

    Raises:
        typer.Exit: When the text is not a positive finite decimal.
    """
    try:
        value = Decimal(text)
    except InvalidOperation:
        refuse(f"refused: {flag} must be a positive decimal")
    if not value.is_finite() or value <= 0:
        refuse(f"refused: {flag} must be a positive decimal")
    return value


def _notional(text: str) -> Decimal:
    """Parse a notional cap at cent precision.

    Args:
        text: Operator-supplied notional text.

    Returns:
        The cap, quantized half-up to ``0.01``.

    Raises:
        typer.Exit: When the text is not a positive decimal of at least one cent.
    """
    value = _positive_decimal(text, "--max-daily-notional-usd")
    limit = Decimal("1e16")
    if value >= limit - _CENT / 2:
        refuse("refused: --max-daily-notional-usd exceeds the stored precision")
    quantized = value.quantize(_CENT, rounding=ROUND_HALF_UP)
    if quantized <= 0:
        refuse("refused: --max-daily-notional-usd is too small to store")
    return quantized


def _optional_notional(text: str | None) -> Decimal | None:
    """Parse a notional flag when it was passed.

    Args:
        text: Raw flag text, or None when the flag was omitted.

    Returns:
        The quantized notional, or None.
    """
    if text is None:
        return None
    return _notional(text.strip())


def _optional_positive_int(value: int | None, flag: str) -> int | None:
    """Reject a non-positive count.

    Args:
        value: Parsed count, or None when the flag was omitted.
        flag: Flag name used in the refusal.

    Returns:
        The count, or None.

    Raises:
        typer.Exit: When the count is not positive.
    """
    if value is None:
        return None
    if not 1 <= value <= 2_147_483_647:
        refuse(f"refused: {flag} must be an integer from 1 to 2147483647")
    return value


def _quantities(values: Sequence[str] | None) -> JsonObject | None:
    """Parse ``INSTRUMENT_PUBLIC_ID=QTY`` pairs.

    Args:
        values: Raw flag values, in order. Empty means the flag was omitted.

    Returns:
        The replacement map, or None when the flag was omitted.

    Raises:
        typer.Exit: On a malformed pair, a duplicate instrument, or a non-positive quantity.
    """
    if not values:
        return None
    parsed: JsonObject = {}
    for raw in values:
        key, separator, amount = raw.partition("=")
        if not separator or not amount.strip():
            refuse("refused: --max-order-qty must be INSTRUMENT_PUBLIC_ID=QTY")
        instrument_public_id = _public_id(key.strip())
        if instrument_public_id is None:
            refuse("refused: unknown instrument public_id")
        if instrument_public_id in parsed:
            refuse("refused: duplicate --max-order-qty instrument")
        parsed[instrument_public_id] = str(_positive_decimal(amount, "--max-order-qty"))
    return parsed


def _request(arguments: _Arguments) -> _Request:
    """Validate flags into a request. The database is not opened.

    Args:
        arguments: Parsed flags.

    Returns:
        The request.

    Raises:
        typer.Exit: When a flag value is blank or not positive.
    """
    user = arguments.user.strip()
    operator = arguments.operator.strip()
    if not user:
        refuse("refused: --user must be a public id or username")
    if not operator:
        refuse("refused: --operator must be a non-empty name")
    return _Request(
        user=user,
        operator=operator,
        provided=_Caps(
            quantity=_quantities(arguments.max_order_qty),
            max_open_orders=_optional_positive_int(arguments.max_open_orders, "--max-open-orders"),
            max_daily_notional_usd=_optional_notional(arguments.max_daily_notional_usd),
            max_cancels_per_minute=_optional_positive_int(
                arguments.max_cancels_per_minute, "--max-cancels-per-minute"
            ),
        ),
        dry_run=arguments.dry_run,
    )


def _has_submit_cap(caps: _Caps) -> bool:
    """Return whether the live submit-cap rule would accept this row.

    Args:
        caps: Merged caps.

    Returns:
        True when a quantity map, an open-order cap, or a notional cap is set.
    """
    if caps.quantity:
        return True
    if caps.max_open_orders is not None:
        return True
    return caps.max_daily_notional_usd is not None


def _require_submit_cap(caps: _Caps) -> None:
    """Refuse a merged row that would not pass the live submit-cap rule.

    Args:
        caps: Merged caps.

    Raises:
        CapsSetRefusalError: When every submit cap is null or empty.
    """
    if _has_submit_cap(caps):
        return
    raise CapsSetRefusalError(_SUBMIT_CAP_REQUIRED)


def _merge(current: _Caps, provided: _Caps) -> _Caps:
    """Overlay passed flags onto the active caps.

    Args:
        current: Active caps, or an empty caps value when no row exists.
        provided: Flags the operator passed.

    Returns:
        The successor caps.
    """
    return _Caps(
        quantity=provided.quantity or current.quantity,
        max_open_orders=provided.max_open_orders or current.max_open_orders,
        max_daily_notional_usd=provided.max_daily_notional_usd or current.max_daily_notional_usd,
        max_cancels_per_minute=provided.max_cancels_per_minute or current.max_cancels_per_minute,
    )


def _decimal_or_none(value: object) -> Decimal | None:
    """Normalize the ORM's numeric value to a decimal when present."""
    if value is None:
        return None
    return Decimal(str(value))


def _caps_from_row(row: UserTradingCaps) -> _Caps:
    """Project an active ORM row into caps.

    Args:
        row: Active ``user_trading_caps`` row.

    Returns:
        The row's caps.
    """
    return _Caps(
        quantity=row.max_order_quantity_per_instrument,
        max_open_orders=row.max_open_orders,
        max_daily_notional_usd=_decimal_or_none(row.max_daily_notional_usd),
        max_cancels_per_minute=row.max_cancels_per_minute,
    )


def _notional_text(value: Decimal | None) -> str | None:
    """Render a notional at cent precision.

    Args:
        value: Notional cap, or None.

    Returns:
        The quantized decimal string, or None.
    """
    if value is None:
        return None
    return format(value.quantize(_CENT, rounding=ROUND_HALF_UP), "f")


def _document(caps: _Caps) -> JsonObject:
    """Render caps as a JSON object.

    Args:
        caps: Caps to render.

    Returns:
        The four axes. Decimals are strings.
    """
    return {
        "max_cancels_per_minute": caps.max_cancels_per_minute,
        "max_daily_notional_usd": _notional_text(caps.max_daily_notional_usd),
        "max_open_orders": caps.max_open_orders,
        "max_order_quantity_per_instrument": caps.quantity,
    }


def _show(value: JsonValue | None) -> str:
    """Render one diff value.

    Args:
        value: JSON value, or None.

    Returns:
        ``null``, a JSON object, or the value's text.
    """
    if value is None:
        return "null"
    if isinstance(value, dict):
        return json.dumps(value, sort_keys=True, separators=(",", ":"))
    return str(value)


def _diff_lines(old: JsonValue, new: JsonObject) -> tuple[str, ...]:
    """Build the old-to-new lines.

    Args:
        old: Previous document, or None when no row existed.
        new: Successor document.

    Returns:
        One line per cap axis.
    """
    previous: JsonObject = old if isinstance(old, dict) else {}
    return tuple(
        f"{field}: {_show(previous.get(field))} -> {_show(new[field])}" for field in _CAP_FIELDS
    )


def _action(dry_run: bool, created: bool) -> str:
    """Name the outcome the operator should read.

    Args:
        dry_run: Whether the command will commit nothing.
        created: Whether no active row existed.

    Returns:
        ``dry-run``, ``created``, or ``replaced``.
    """
    if dry_run:
        return "dry-run"
    if created:
        return "created"
    return "replaced"


def _report(
    user: User, request: _Request, current: UserTradingCaps | None, merged: _Caps
) -> _Report:
    """Build the printed diff and the audit body.

    Args:
        user: Active human user.
        request: Validated invocation.
        current: Active caps row, or None.
        merged: Successor caps.

    Returns:
        The report. It does not include the password or the email.
    """
    old: JsonValue = None if current is None else _document(_caps_from_row(current))
    new = _document(merged)
    return _Report(
        user_public_id=user.public_id,
        username=user.username,
        operator=request.operator,
        action=_action(request.dry_run, current is None),
        lines=_diff_lines(old, new),
        old=old,
        new=new,
    )


def _audit_payload(report: _Report) -> str:
    """Serialize the audit document stored on the control row.

    Args:
        report: Diff already shown to the operator.

    Returns:
        JSON text with the operator, the user, and the old and new caps.
    """
    payload: JsonObject = {
        "new": report.new,
        "old": report.old,
        "operator": report.operator,
        "user_public_id": report.user_public_id,
        "username": report.username,
    }
    return json.dumps(payload, sort_keys=True, separators=(",", ":"))


def _empty_caps() -> _Caps:
    """Return caps with every axis unbounded.

    Returns:
        An empty caps value.
    """
    return _Caps(
        quantity=None,
        max_open_orders=None,
        max_daily_notional_usd=None,
        max_cancels_per_minute=None,
    )


async def _resolve_user(session: AsyncSession, key: str, *, lock: bool) -> User:
    """Resolve an active user by public id, then by username.

    Args:
        session: Reserved write session.
        key: Public id or username.
        lock: Serialize edits resolved through either username or public id.

    Returns:
        The active user.

    Raises:
        CapsSetRefusalError: When no active user matches.
    """
    active = select(User).where(User.is_active.is_(True), *where_active(User, datetime.now(UTC)))
    if lock:
        active = active.with_for_update()
    public_id = _public_id(key)
    if public_id is not None:
        by_public_id = await session.scalar(active.where(User.public_id == public_id))
        if by_public_id is not None:
            return _require_current_user(by_public_id)
    by_username = await session.scalar(active.where(User.username == key))
    if by_username is None:
        raise CapsSetRefusalError("refused: unknown user")
    return _require_current_user(by_username)


def _require_current_user(user: User) -> User:
    """Refuse a historical user version that was closed while the lock was acquired."""
    if is_open_ended_version(user.known_to):
        return user
    raise CapsSetRefusalError("refused: user version changed; retry with the current user")


def _require_human(user: User) -> None:
    """Refuse AI principals.

    Args:
        user: Resolved active user.

    Raises:
        CapsSetRefusalError: When the user is not a human role.
    """
    if user.role in _HUMAN_ROLES:
        return
    raise CapsSetRefusalError(
        "refused: caps-set edits human users only. "
        "Delegate caps use the delegate provisioning path."
    )


async def _require_instruments(
    session: AsyncSession, instrument_public_ids: tuple[str, ...]
) -> None:
    """Refuse quantity keys that are not active instruments.

    Args:
        session: Reserved write session.
        instrument_public_ids: Instrument public ids in the successor quantity map.

    Raises:
        CapsSetRefusalError: When any id has no active instrument row.
    """
    if not instrument_public_ids:
        return
    if any(_public_id(key) is None for key in instrument_public_ids):
        raise CapsSetRefusalError("refused: unknown instrument public_id")
    found = set(
        (
            await session.execute(
                select(Instrument.public_id).where(
                    Instrument.public_id.in_(instrument_public_ids),
                    *where_active(Instrument, datetime.now(UTC)),
                )
            )
        )
        .scalars()
        .all()
    )
    if found != set(instrument_public_ids):
        raise CapsSetRefusalError("refused: unknown instrument public_id")


async def _active_caps(session: AsyncSession, user_public_id: str) -> UserTradingCaps | None:
    """Load the active caps row.

    Args:
        session: Reserved write session.
        user_public_id: User whose caps are being set.

    Returns:
        The active row, or None.
    """
    rows = await session.scalars(
        select(UserTradingCaps).where(UserTradingCaps.user_public_id == user_public_id)
    )
    return next(iter(filter_open_versions(rows.all())), None)


async def _persist(
    session: AsyncSession,
    user: User,
    merged: _Caps,
    report: _Report,
    now: datetime,
) -> None:
    """Close the active caps version, insert the successor, and audit it.

    Args:
        session: Reserved write session.
        user: Human user whose caps change.
        merged: Successor caps.
        report: Audit body.
        now: Close and insert clock.
    """
    tracker = SequenceTracker()
    new_values: dict[str, object] = {
        "user_public_id": user.public_id,
        "max_order_quantity_per_instrument": merged.quantity,
        "max_open_orders": merged.max_open_orders,
        "max_daily_notional_usd": merged.max_daily_notional_usd,
        "max_cancels_per_minute": merged.max_cancels_per_minute,
        "session_id": tracker.session_id,
        "sequence_id": tracker.next_sequence("cli.user_trading_caps"),
    }
    successor: UserTradingCaps = await close_and_insert(
        session,
        UserTradingCaps,
        [UserTradingCaps.user_public_id == user.public_id],
        new_values,
        now,
    )
    session.add(
        Control(
            transport="cli",
            direction="inbound",
            message_type="caps-set",
            outcome="ok",
            detail=None,
            payload=_audit_payload(report),
            client_session_id=None,
            client_public_id=None,
            session_id=tracker.session_id,
            sequence_id=tracker.next_sequence("cli.control"),
            timestamp=successor.timestamp,
        )
    )


async def _apply(repository: Repository, request: _Request) -> _Report:
    """Validate the user and instruments, then write or roll back.

    Args:
        repository: Repository for the configured database.
        request: Validated invocation.

    Returns:
        The diff. A dry run has already rolled back.

    Raises:
        CapsSetRefusalError: When the user, role, instruments, or merged caps are refused.
    """
    async with repository.session() as session:
        if not request.dry_run:
            await begin_scd2_write(session)
        user = await _resolve_user(session, request.user, lock=not request.dry_run)
        _require_human(user)
        current = await _active_caps(session, user.public_id)
        current_caps = _empty_caps() if current is None else _caps_from_row(current)
        merged = _merge(current_caps, request.provided)
        _require_submit_cap(merged)
        quantity = merged.quantity
        await _require_instruments(session, tuple(quantity) if isinstance(quantity, dict) else ())
        report = _report(user, request, current, merged)
        if request.dry_run:
            await session.rollback()
            return report
        await _persist(session, user, merged, report, datetime.now(UTC))
        await session.commit()
        return report


def _print_report(report: _Report, database: str) -> None:
    """Print the diff and a credential-free database identity.

    Args:
        report: Diff to print.
        database: Credential-free database identity.
    """
    typer.echo(f"user={report.user_public_id} action={report.action}")
    for line in report.lines:
        typer.echo(line)
    typer.echo(f"target database: {database}")


async def _execute(request: _Request) -> None:
    """Run one invocation and print its diff.

    Args:
        request: Validated invocation.

    Raises:
        typer.Exit: On a refusal or an unexpected failure. The failure line
            names the exception class and SQLSTATE only.
    """
    try:
        db_url = get_bootstrap_settings().db_url
        database = database_identity(db_url)
        try:
            report = await _apply(get_repository(db_url), request)
        finally:
            await dispose_repositories()
    except CapsSetRefusalError as error:
        refuse(error.message)
    except Exception as error:
        refuse(f"failed: {failure_text(error)}")
    _print_report(report, database)


def caps_set(ctx: typer.Context) -> None:
    """Set a human user's trading caps.

    Options, read by this command's own parser (``--help`` lists them):
    ``--user`` (public id or username), ``--operator`` (audit name),
    ``--max-open-orders``, ``--max-daily-notional-usd``,
    ``--max-order-qty INSTRUMENT_PUBLIC_ID=QTY`` (repeatable),
    ``--max-cancels-per-minute``, and ``--dry-run``.

    Args:
        ctx: Context whose extra arguments are the command's options.

    Raises:
        typer.Exit: Refusals and unexpected failures exit 1. A dry run that
            only prints a diff exits 0.
    """
    asyncio.run(_execute(_request(_arguments(ctx.args))))
