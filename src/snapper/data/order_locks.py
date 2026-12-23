"""The one lock order shared by every writer of order-resolution state.

Writers that decide whether an order is resolved, or that write evidence
proof reads, serialise on the same transaction-scoped locks, always taken as
the first statements of their transaction and always in this order:

1. ``READ COMMITTED`` on PostgreSQL, so each statement after a lock wait
   reads what the previous holder committed. SQLite reserves the database
   with ``BEGIN IMMEDIATE`` instead and takes no further lock.
2. The wallet's execution fence (``hashtext('execution_fence')``,
   ``hashtext(wallet)``), when the writer can admit or reopen exposure: live
   CREATE admission and the late-fill reopen.
3. One order lock per client order id, ``hashtextextended(
   'order_resolution:<wallet>:<client order id>', 0)``, in ascending client
   order id: proof, holds, refusals, parking, the ``order_terminal``
   record-once insert, and the owner reset.

Nothing takes the fence after an order lock, so two writers can never wait on
each other in a cycle. The wallet is spelled canonically, so every alias of a
UUID maps to one lock.

The wallet transaction takes order locks later than its first statements. It
holds the fence from the start and runs in ``READ COMMITTED``. The account
snapshot locks each order that Kraken shows although its reservation is closed,
in the same ascending order, and keeps the locks until the account read ends. So
a proof of such an order can wait a few seconds. The send claim then locks its
own order.
"""

from collections.abc import Iterable
from typing import Final
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

ORDER_LOCK_PREFIX: Final = "order_resolution"


def canonical_wallet(wallet_public_id: str) -> str:
    """Spell a wallet the way PostgreSQL's ``uuid`` column stores it.

    Args:
        wallet_public_id: Wallet identity in any spelling.

    Returns:
        The canonical UUID spelling, or the input when it is not a UUID.
    """
    try:
        return str(UUID(wallet_public_id))
    except ValueError:
        return wallet_public_id


def order_lock_name(wallet_public_id: str, client_order_id: str) -> str:
    """Return the advisory lock name of one order.

    Args:
        wallet_public_id: Wallet of the order.
        client_order_id: Client order id.

    Returns:
        ``order_resolution:<canonical wallet>:<client order id>``.
    """
    return f"{ORDER_LOCK_PREFIX}:{canonical_wallet(wallet_public_id)}:{client_order_id}"


def _unsupported(dialect: str) -> NotImplementedError:
    """Build the fail-closed error for a dialect without these locks."""
    return NotImplementedError(f"order resolution locks not implemented for dialect={dialect}")


async def begin_serialised(session: AsyncSession, dialect: str) -> None:
    """Open the transaction with the isolation every lock holder relies on.

    Args:
        session: Fresh session whose transaction this opens.
        dialect: Repository dialect name.

    Raises:
        NotImplementedError: For a dialect other than PostgreSQL or SQLite.
    """
    if dialect == "postgresql":
        await session.execute(text("SET TRANSACTION ISOLATION LEVEL READ COMMITTED"))
    elif dialect == "sqlite":
        await session.execute(text("BEGIN IMMEDIATE"))
    else:
        raise _unsupported(dialect)


async def lock_wallet_fence(session: AsyncSession, dialect: str, wallet_public_id: str) -> None:
    """Take the wallet's execution fence; SQLite's write reservation already covers it.

    Args:
        session: Session whose transaction holds the lock until it ends.
        dialect: Repository dialect name.
        wallet_public_id: Wallet to fence.

    Raises:
        NotImplementedError: For a dialect other than PostgreSQL or SQLite.
    """
    if dialect == "postgresql":
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtext('execution_fence'), hashtext(:wid))"),
            {"wid": canonical_wallet(wallet_public_id)},
        )
    elif dialect != "sqlite":
        raise _unsupported(dialect)


async def lock_orders(
    session: AsyncSession, dialect: str, wallet_public_id: str, client_order_ids: Iterable[str]
) -> list[str]:
    """Take the order locks of one wallet's orders in ascending client order id.

    Args:
        session: Session whose transaction holds the locks until it ends.
        dialect: Repository dialect name.
        wallet_public_id: Wallet of the orders.
        client_order_ids: Orders to lock; duplicates are locked once.

    Returns:
        The locked client order ids, in lock order.

    Raises:
        NotImplementedError: For a dialect other than PostgreSQL or SQLite.
    """
    ordered = sorted(set(client_order_ids))
    if dialect == "sqlite":
        return ordered
    if dialect != "postgresql":
        raise _unsupported(dialect)
    for client_order_id in ordered:
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:name, 0))"),
            {"name": order_lock_name(wallet_public_id, client_order_id)},
        )
    return ordered


async def begin_order_transaction(
    session: AsyncSession,
    dialect: str,
    wallet_public_id: str,
    client_order_ids: Iterable[str],
    *,
    fence: bool = False,
) -> None:
    """Open a transaction holding the documented locks, as its first statements.

    Args:
        session: Fresh session whose transaction this opens.
        dialect: Repository dialect name.
        wallet_public_id: Wallet of the orders.
        client_order_ids: Orders the transaction decides about.
        fence: Also take the wallet's execution fence, before the order locks.

    Raises:
        NotImplementedError: For a dialect other than PostgreSQL or SQLite.
    """
    await begin_serialised(session, dialect)
    if fence:
        await lock_wallet_fence(session, dialect, wallet_public_id)
    await lock_orders(session, dialect, wallet_public_id, client_order_ids)
