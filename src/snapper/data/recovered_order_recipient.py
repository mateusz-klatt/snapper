"""Resolve the original alert recipient for an order recovered after executor restart.

``Order`` rows carry wallet and operator scope but do not store ``user_public_id``.
When an executor restarts and recovers an open or confirmed-terminal order row,
this module recovers the original author's ``user_public_id`` solely from a unique
active durable ``create``/``submit`` :class:`TradeCommand` that provably matches
across venue, order, and account scope:

- Rejects blank scope fields immediately.
- Matches current open revisions via ``where_current_revision`` of ``create`` /
  ``submit`` commands on ``(client_order_id, exchange, mode)`` and canonical
  ``wallet_public_id``.
- Counts every matching active command in that wallet scope toward ambiguity,
  including rows whose ``user_public_id`` is null; zero or multiple matches return
  ``None``.
- Verifies ``instrument``, ``side``, ``operator_public_id``, optional
  ``exchange_order_id``, and optional ``plan_public_id`` before returning a
  non-blank ``user_public_id``. Never substitutes wallet owners, operators, or
  the current session.
"""

from dataclasses import dataclass

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.data.models import TradeCommand
from snapper.data.models import where_current_revision
from snapper.data.order_locks import canonical_wallet

_CREATE_COMMAND_TYPES = ("create", "submit")


@dataclass(frozen=True, slots=True)
class RecoveredOrderRecipientScope:
    """Exact venue, order, and account identity for recovering an alert recipient.

    Attributes:
        client_order_id: Recovered order's client order identifier.
        exchange: Execution venue of the recovered order.
        mode: Execution mode (``live`` or ``paper``).
        instrument: Native symbol of the recovered order.
        side: Order side (``buy`` or ``sell``).
        wallet_public_id: Owning wallet UUID from the recovered order row.
        operator_public_id: Originating operator UUID, or ``None``.
        exchange_order_id: Verified venue order identifier, or ``None``.
        plan_public_id: Originating execution plan UUID on the order row, or ``None``.
    """

    client_order_id: str
    exchange: str
    mode: str
    instrument: str
    side: str
    wallet_public_id: str
    operator_public_id: str | None
    exchange_order_id: str | None = None
    plan_public_id: str | None = None


def _matches_recovered_scope(
    command: TradeCommand,
    scope: RecoveredOrderRecipientScope,
) -> bool:
    """Verify order and account fields on the unique candidate CREATE command.

    Args:
        command: Unique active ``create``/``submit`` command for the wallet scope.
        scope: Recovered order scope to match against.

    Returns:
        ``True`` only when every scoped order and account field agrees.
    """
    if (
        command.instrument != scope.instrument
        or command.side != scope.side
        or command.operator_public_id != scope.operator_public_id
    ):
        return False
    if scope.exchange_order_id is not None and command.exchange_order_id not in (
        None,
        scope.exchange_order_id,
    ):
        return False
    return not (scope.plan_public_id is not None and command.plan_public_id != scope.plan_public_id)


async def resolve_recovered_order_alert_recipient(
    session: AsyncSession,
    scope: RecoveredOrderRecipientScope,
) -> str | None:
    """Resolve an unambiguous alert recipient for a recovered order row.

    Args:
        session: Open caller-owned SQLAlchemy async session.
        scope: Exact venue, order, and account identity of the recovered order.

    Returns:
        Original author's non-blank ``user_public_id`` when one durable
        ``create``/``submit`` command provably matches ``scope``, otherwise ``None``.
    """
    wallet_key = canonical_wallet(scope.wallet_public_id)
    if not (
        scope.client_order_id
        and scope.exchange
        and scope.mode
        and scope.instrument
        and scope.side
        and wallet_key
    ):
        return None
    result = await session.execute(
        select(TradeCommand).where(
            TradeCommand.client_order_id == scope.client_order_id,
            TradeCommand.exchange == scope.exchange,
            TradeCommand.mode == scope.mode,
            TradeCommand.command_type.in_(_CREATE_COMMAND_TYPES),
            where_current_revision(TradeCommand.known_to),
        )
    )
    wallet_matches = [
        cmd
        for cmd in result.scalars().all()
        if canonical_wallet(cmd.wallet_public_id or "") == wallet_key
    ]
    if len(wallet_matches) != 1:
        return None
    command = wallet_matches[0]
    if not _matches_recovered_scope(command, scope):
        return None
    user_id = command.user_public_id
    if not user_id or not user_id.strip():
        return None
    return user_id
