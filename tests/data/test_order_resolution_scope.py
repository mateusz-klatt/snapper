"""Resolution evidence must refer to the wallet holding the live guard."""

from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from sqlalchemy import select

from snapper.application.trade.order_resolution import OrderResolutionGuard
from snapper.data.models import OrderResolutionFact
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.order_resolution_store import release_by_owner
from snapper.data.order_resolution_store import unresolved_reason
from snapper.data.repository import SQLAlchemyRepository
from tests.data.test_order_resolution_store import _started
from tests.helpers.order_resolution import NOW
from tests.helpers.order_resolution import SESSION
from tests.helpers.order_resolution import WALLET
from tests.helpers.order_resolution import command_row
from tests.helpers.order_resolution import guard_row
from tests.helpers.order_resolution import key
from tests.helpers.order_resolution import seed_trade_command


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Use a private database so duplicate client identifiers cannot leak across cases."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'scope.db').as_posix()}")
    await repo.create_all()
    try:
        yield repo
    finally:
        await repo.engine.dispose()


async def test_foreign_rejection_cannot_release_an_unrelated_wallet(
    repository: SQLAlchemyRepository,
) -> None:
    """A rejection on the same exchange and client id cannot cross a wallet boundary.

    Given: one wallet has an open guard and another has a rejected order.
    When: resolution looks for terminal evidence of the first wallet.
    Then: its order remains unresolved and the foreign rejection is ignored.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await repository.insert_venue_event(
        {
            "event_type": "order_rejected",
            "wallet_public_id": SESSION,
            "shard_key": "kraken.BTC-USD.live.wbbbbbbbbbbbb",
            "exchange": "kraken",
            "mode": "live",
            "instrument": "BTC-USD",
            "client_order_id": "cid-1",
            "timestamp": NOW,
            "received_at": NOW,
            "session_id": SESSION,
            "sequence_id": 1,
        }
    )
    assert (await store.prove_and_release(key(), NOW)).outcome == "not_terminal"
    assert [row.key for row in await store.list_open()] == [key()]


@pytest.mark.parametrize(("wallet", "mode"), [(SESSION, "live"), (WALLET, "paper")])
async def test_unrelated_expiry_does_not_prove_a_live_order_was_never_sent(
    repository: SQLAlchemyRepository, wallet: str, mode: str
) -> None:
    """An undispatched expired order only proves absence within its own scope.

    Given: a live guard and an expired command for a different wallet or mode.
    When: proof searches for the guarded order's backing command.
    Then: the unrelated expiry cannot release the guard.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    other = command_row("cid-1", "expired")
    other["wallet_public_id"] = wallet
    other["mode"] = mode
    other["shard_key"] = f"kraken.BTC-USD.{mode}.w{wallet[-12:]}"
    await seed_trade_command(repository, other)
    assert (await store.prove_and_release(key(), NOW)).outcome == "not_terminal"
    assert [row.key for row in await store.list_open()] == [key()]


@pytest.mark.parametrize("status", ["expired", "cancelled"])
async def test_started_send_overrides_pre_dispatch_command_status(
    repository: SQLAlchemyRepository, status: str
) -> None:
    """A wallet send marker takes precedence over an apparent pre-send expiry.

    Given: no venue events and a terminal command without a dispatch timestamp.
    When: the wallet has durably recorded that the venue call could have begun.
    Then: proof cannot conclude that the order was never sent.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await seed_trade_command(repository, command_row("cid-1", status))
    await _started(repository, "cid-1")
    assert (await store.prove_and_release(key(), NOW)).outcome == "not_terminal"
    assert [row.key for row in await store.list_open()] == [key()]


async def test_ambiguous_live_commands_do_not_prove_pre_dispatch_expiry(
    repository: SQLAlchemyRepository,
) -> None:
    """A competing active command invalidates proof of a pre-send expiry.

    Given: two live submit rows share one wallet, venue and client order id.
    When: one expired without a dispatch stamp while the other was dispatched.
    Then: proof keeps the guard open instead of picking an arbitrary row.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await seed_trade_command(repository, command_row("cid-1", "expired"))
    await seed_trade_command(repository, command_row("cid-1", "dispatched"))
    assert (await store.prove_and_release(key(), NOW)).outcome == "not_terminal"
    assert [row.key for row in await store.list_open()] == [key()]


async def test_unbookable_fill_on_a_held_order_survives_restart(
    repository: SQLAlchemyRepository,
) -> None:
    """An existing recovery hold cannot hide an unidentified fill.

    Given: the executor has parked an order for recovery review.
    When: the coordinator receives the same unidentified fill twice and restarts.
    Then: projection stays blocked, the original hold survives and only one
        additional fact records the fill until an audited reset.
    """
    store = OrderResolutionStore(repository)
    await store.park_for_review(guard_row(), "recovery failed", NOW)
    guard = OrderResolutionGuard(store, lambda: NOW)
    for _ in range(2):
        await guard.park_unbookable_fill(guard_row())
    scope = (WALLET, "kraken", "BTC-USD")
    assert guard.has_unbookable_fill(scope)
    await store.park_for_review(guard_row(), "still unrecovered", NOW)
    guard.reset()
    await guard.rebuild([])
    assert guard.has_unbookable_fill(scope)
    assert (await store.prove_and_release(key(), NOW)).outcome == "held"
    rows = await store.list_open()
    assert [row.key for row in rows] == [key()]
    async with repository.session() as session:
        assert await unresolved_reason(session, WALLET, "kraken", "cid-1") == "fill_without_exec_id"
        kinds = await session.scalars(select(OrderResolutionFact.kind))
        assert sorted(kinds) == ["fill_without_exec_id", "recovery_review"]
        await release_by_owner(session, rows, ("owner", "verified"), NOW)
        await session.commit()
    await guard.refresh()
    assert not guard.has_unbookable_fill(scope)
    assert not await store.list_open()
