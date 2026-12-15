"""The one admission point for every live CREATE trade command.

Every writer of a live ``create`` or ``submit`` command calls
:func:`admit_live_create` inside the transaction that inserts the command,
while it holds the wallet's execution fence. The function refuses an order
that could increase exposure while the wallet and instrument have an
unresolved order, and otherwise adds the order's own guard row to the same
transaction. The command, its guard and the outbox row (the command row is
what the outbox polls) therefore commit together or not at all.

The writers are ``SQLAlchemyRepository.insert_trade_command`` (engine
strategy orders, manual REST and MCP orders, execution-plan children),
``insert_paired_compensation_command`` and
``claim_leg_and_insert_flatten_command`` (guard scanner), and the one-shot
journal's ``_insert_admitted_command``. ``tests/meta`` pins that list.

Admission rule: with no open guard on the scope, every order is admitted.
With open guards, an order is admitted only when it is reduce-only, or when
it opposes the booked position and its size plus the unbooked remainder of
the guarded orders on its side fits inside that position. The booked
position is the scope's current trade projection checkpoint.
"""

from collections.abc import Sequence
from typing import Final

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.types import ExecutionModeEnum
from snapper.core.types import TradeSideEnum
from snapper.data.models import OrderResolutionGuard
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.models import where_current_revision
from snapper.data.order_resolution_store import list_open_guards
from snapper.data.repository_types import OrderResolutionGuardInsertRow
from snapper.data.repository_types import TradeCommandInsertRow

REFUSAL_CODE: Final = "order-resolution-pending"
LIVE_CREATE_TYPES: Final = frozenset({"create", "submit"})
_REDUCTION_TOLERANCE: Final = 1e-9


class OrderResolutionRefusalError(Exception):
    """A live CREATE was refused because it could add exposure to an unresolved scope."""

    def __init__(self, detail: str) -> None:
        """Keep the stable refusal code and the human detail.

        Args:
            detail: Why the order is not proven to only reduce the position.
        """
        self.refusal_reason = REFUSAL_CODE
        self.detail = detail
        super().__init__(f"{REFUSAL_CODE}: {detail}")


def is_live_create(row: TradeCommandInsertRow) -> bool:
    """Return whether a command row is a live CREATE that needs admission.

    Args:
        row: Command insert row.

    Returns:
        True for a live ``create`` or ``submit`` command of a wallet.
    """
    return (
        row.get("mode") == ExecutionModeEnum.LIVE
        and row.get("command_type") in LIVE_CREATE_TYPES
        and bool(row.get("wallet_public_id"))
    )


def exposure_refusal(
    pending: Sequence[tuple[str, float]],
    side: str,
    quantity: float,
    position_qty: float,
    *,
    reduce_only: bool,
) -> str | None:
    """Refuse an order unless it is proven to only reduce the booked position.

    Args:
        pending: Side and unbooked quantity of every unresolved order on the scope.
        side: Order side.
        quantity: Order size in the position's units.
        position_qty: Booked signed position.
        reduce_only: Whether the venue enforces reduce-only for this order.

    Returns:
        None when the order is admitted, otherwise a refusal detail.
    """
    if not pending or reduce_only:
        return None
    direction = 1.0 if side == TradeSideEnum.BUY else -1.0
    if position_qty * direction >= 0.0:
        return f"{len(pending)} unresolved order(s); the order would add exposure"
    same_side = sum(unbooked for pending_side, unbooked in pending if pending_side == side)
    if quantity + same_side <= abs(position_qty) * (1.0 + _REDUCTION_TOLERANCE):
        return None
    return (
        f"{len(pending)} unresolved order(s); size {quantity} plus unbooked {same_side} "
        f"exceeds the booked position {abs(position_qty)}"
    )


def guard_row_for_command(row: TradeCommandInsertRow) -> OrderResolutionGuardInsertRow:
    """Build the guard row that commits in the same transaction as a live command.

    Args:
        row: The command insert row.

    Returns:
        The guard row.
    """
    return {
        "wallet_public_id": row["wallet_public_id"],
        "exchange": str(row["exchange"]),
        "client_order_id": row["client_order_id"],
        "instrument": row["instrument"],
        "side": str(row["side"]),
        "quantity": float(row["quantity"]),
        "opened_at": row["created_at"],
    }


async def booked_scope_position(session: AsyncSession, row: TradeCommandInsertRow) -> float:
    """Read the booked position of a live wallet and instrument from its checkpoint.

    A live command's shard key is the canonical live scope key, which is also
    the key of the scope's trade projection checkpoint.

    Args:
        session: The command's session.
        row: Live command naming the wallet, exchange and instrument.

    Returns:
        The current checkpoint's position, 0.0 when the scope has none.
    """
    position = await session.scalar(
        select(TradeProjectionCheckpoint.position_qty).where(
            TradeProjectionCheckpoint.shard_key == row["shard_key"],
            TradeProjectionCheckpoint.wallet_public_id == row["wallet_public_id"],
            where_current_revision(TradeProjectionCheckpoint.known_to),
        )
    )
    return float(position or 0.0)


async def admit_live_create(
    session: AsyncSession, row: TradeCommandInsertRow
) -> OrderResolutionGuardInsertRow | None:
    """Admit a live CREATE and stage its guard in the command's transaction.

    The caller has begun the command's transaction and holds the wallet's
    execution fence, so admissions of one wallet are serialised.

    A malformed live CREATE without a side or quantity stages nothing: the
    command's own NOT NULL columns refuse it in this transaction, so it never
    commits and the store's integrity error reaches the caller unchanged.

    Args:
        session: The command's session.
        row: Command about to be inserted in this session.

    Returns:
        The staged guard row, or None for a command that needs no admission.

    Raises:
        OrderResolutionRefusalError: The order could add exposure to a scope
            with an unresolved order.
    """
    if not is_live_create(row) or row.get("side") is None or row.get("quantity") is None:
        return None
    guard = guard_row_for_command(row)
    open_guards = await list_open_guards(
        session,
        wallet_public_id=guard["wallet_public_id"],
        exchange=guard["exchange"],
        instrument=guard["instrument"],
    )
    if open_guards:
        pending = [(g.side, max(g.quantity - g.booked, 0.0)) for g in open_guards]
        refusal = exposure_refusal(
            pending,
            guard["side"],
            guard["quantity"],
            await booked_scope_position(session, row),
            reduce_only=bool(row.get("reduce_only")),
        )
        if refusal is not None:
            raise OrderResolutionRefusalError(refusal)
    session.add(OrderResolutionGuard(**guard))
    return guard
