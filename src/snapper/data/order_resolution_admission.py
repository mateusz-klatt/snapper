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

With open guards, only an exit covered by a fresh wallet snapshot after
deducting all outstanding claims can pass. The projection checkpoint and
the coordinator's local mirror play no part in this decision.
"""

from typing import Final

from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.live_halt_risk import LIVE_HALT_RETRYABLE_CODES
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.live_wallet_risk import exit_claims
from snapper.core.live_wallet_risk import uncovered_quantity
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.data.live_halt_store import wallet_reservation_claims
from snapper.data.live_wallet_inventory import WalletInventory
from snapper.data.live_wallet_inventory import command_wallet_terms
from snapper.data.models import OrderResolutionGuard
from snapper.data.order_locks import canonical_wallet
from snapper.data.order_resolution_store import list_open_guards
from snapper.data.repository_types import OrderResolutionGuardInsertRow
from snapper.data.repository_types import TradeCommandInsertRow

REFUSAL_CODE: Final = "order-resolution-pending"
EXIT_RETRYABLE_CODES: Final[frozenset[str]] = LIVE_HALT_RETRYABLE_CODES | {
    REFUSAL_CODE,
    LIVE_WALLET_EXPOSURE_UNVERIFIABLE,
}
"""Refusals that a protective or one-shot exit retries, as later evidence can clear them.

An unresolved order on the scope closes on its own, and a fresh wallet snapshot
can prove the exit before that. Wallet evidence that is missing, stale or
unreadable comes back with the next good account read. Giving up on the first
refusal would leave the position without its exit. The plan service alerts while
a protective close waits, and a one-shot sell stops retrying at its exit deadline.
"""
LIVE_CREATE_TYPES: Final = frozenset({"create", "submit"})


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


def guard_row_for_command(row: TradeCommandInsertRow) -> OrderResolutionGuardInsertRow:
    """Build the guard row that commits in the same transaction as a live command.

    Guard keys use the same UUID spelling as the wallet fence and reservations.
    The command retains the caller's original spelling.

    Args:
        row: The command insert row.

    Returns:
        The guard row.
    """
    return {
        "wallet_public_id": canonical_wallet(row["wallet_public_id"]),
        "exchange": str(row["exchange"]),
        "client_order_id": row["client_order_id"],
        "instrument": row["instrument"],
        "side": str(row["side"]),
        "quantity": float(row["quantity"]),
        "opened_at": row["created_at"],
    }


async def _covered_exit(session: AsyncSession, row: TradeCommandInsertRow, wallet_id: str) -> bool:
    """Require a matching, unsent Kraken reservation and enough unclaimed inventory.

    The caller holds the wallet fence. Match final send admission by retaining
    the full claim of a sibling until its release is confirmed. Count a late
    contradiction only once even if the original reservation remains open.
    A margin order without reduce-only can cross zero, even when the snapshot
    contains a larger opposite position. An evidence read error aborts the
    transaction and must never be recorded as a permanent rejection.
    """
    if row["exchange"] != ExchangeEnum.KRAKEN:
        return False
    terms = command_wallet_terms(row)
    if terms.reduces is None:
        return False
    store = WalletInventory(session, wallet_id)
    reservations = await store.reservations()
    candidate = reservations.get(row["client_order_id"])
    if candidate is None or candidate.send is not None or candidate.terms != terms:
        return False
    contradicted, unconfirmed = await wallet_reservation_claims(session, wallet_id)
    reservations.update(contradicted)
    reservations.update({item.client_id: item for item in unconfirmed})
    del reservations[row["client_order_id"]]
    evidence = (await store.fresh_snapshot()).evidence
    return uncovered_quantity(evidence, terms, exit_claims(evidence, reservations.values())) == 0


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
    if open_guards and not await _covered_exit(session, row, guard["wallet_public_id"]):
        raise OrderResolutionRefusalError(
            f"{len(open_guards)} unresolved order(s), no fully covered exit proved"
        )
    session.add(OrderResolutionGuard(**guard))
    return guard
