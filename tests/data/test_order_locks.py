"""The single lock order every guard writer takes, pinned as SQL statements.

The PostgreSQL witness in ``test_order_resolution_pg.py`` checks the same
order against a real server.
"""

from unittest.mock import AsyncMock

import pytest

from snapper.data import order_locks
from tests.helpers.order_resolution import WALLET


def statements(session: AsyncMock) -> list[tuple[str, dict[str, str]]]:
    """Return the SQL text and parameters of each statement a mock session ran."""
    calls = session.execute.await_args_list
    return [(str(call.args[0]), call.args[1] if len(call.args) > 1 else {}) for call in calls]


async def test_postgresql_lock_order_is_fence_then_orders_by_cid() -> None:
    """Every guard writer takes the wallet fence first, then order locks by client id.

    Given: a PostgreSQL transaction for two orders of one wallet, with the fence,
    When: it begins,
    Then: READ COMMITTED comes first, then the execution fence, then one
        order lock per client order id in ascending order, each keyed by the
        canonical wallet and the client order id.
    """
    session = AsyncMock()
    await order_locks.begin_order_transaction(
        session, "postgresql", WALLET.upper(), ["cid-b", "cid-a", "cid-b"], fence=True
    )

    ran = statements(session)
    assert "READ COMMITTED" in ran[0][0]
    assert "execution_fence" in ran[1][0] and ran[1][1] == {"wid": WALLET}
    assert [values["name"] for _, values in ran[2:]] == [
        order_locks.order_lock_name(WALLET, "cid-a"),
        order_locks.order_lock_name(WALLET, "cid-b"),
    ]
    assert order_locks.order_lock_name(WALLET, "cid-a") == f"order_resolution:{WALLET}:cid-a"


async def test_sqlite_and_unknown_dialects() -> None:
    """SQLite reserves the database once; any other dialect fails closed.

    Given: a SQLite and an unknown dialect,
    When: an order transaction begins,
    Then: SQLite issues one BEGIN IMMEDIATE and the unknown dialect raises.
    """
    session = AsyncMock()
    await order_locks.begin_order_transaction(
        session, "sqlite", "not-a-uuid", ["cid-1"], fence=True
    )
    assert [sql for sql, _ in statements(session)] == ["BEGIN IMMEDIATE"]
    assert order_locks.canonical_wallet("not-a-uuid") == "not-a-uuid"
    with pytest.raises(NotImplementedError):
        await order_locks.begin_order_transaction(session, "mysql", WALLET, [])
    with pytest.raises(NotImplementedError):
        await order_locks.lock_wallet_fence(session, "mysql", WALLET)
    with pytest.raises(NotImplementedError):
        await order_locks.lock_orders(session, "mysql", WALLET, ["cid-1"])
