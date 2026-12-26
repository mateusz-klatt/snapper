"""A Kraken order ID that can't be stored at once alerts only after a second failure."""

import asyncio
import contextlib
from collections.abc import AsyncIterator
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade import live_wallet_reconciliation
from snapper.application.trade.live_wallet_reconciliation import KrakenWalletAdmission
from snapper.application.trade.live_wallet_reconciliation import WalletSafetyIssue
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.messaging.executors import base as executor_base
from tests.application.trade import test_live_wallet_admission as wallet_admission_tests
from tests.application.trade.test_live_wallet_admission import WalletCase

wallet_case = wallet_admission_tests.wallet_case
wallet_clock = wallet_admission_tests.wallet_clock

type Fence = Callable[[str], AbstractAsyncContextManager[AsyncSession]]


@dataclass
class _Placements:
    """One gate with an alert handoff, and a wallet fence that the test can replace."""

    case: WalletCase
    gate: KrakenWalletAdmission
    alerts: MagicMock
    monkeypatch: pytest.MonkeyPatch
    writer: Fence

    def use(self, fence: Fence) -> None:
        """Replace the wallet fence of the gate's repository."""
        self.monkeypatch.setattr(self.case.primary, "live_wallet_writer", fence)

    async def place(self, request: ExchangeOrderRequest, fence: Fence) -> str:
        """Place one order while ``fence`` replaces the wallet fence from Kraken's answer on."""
        self.use(self.writer)
        await self.case.command(request)
        exchange_id = f"O-{request.client_order_id}"

        def accept(_request: ExchangeOrderRequest) -> SimpleNamespace:
            """Swap the fence while Kraken's answer is in flight."""
            self.use(fence)
            return SimpleNamespace(id=exchange_id)

        self.case.venue.create_order.side_effect = accept
        placed = await self.gate.submit(request)
        assert placed.id == exchange_id
        return exchange_id

    def busy(self, hold_s: float) -> Fence:
        """Build a fence that another holder keeps for a while before each use."""

        @contextlib.asynccontextmanager
        async def wait_then_write(wallet_id: str) -> AsyncIterator[AsyncSession]:
            """Wait like behind an account reading, then hold the real fence."""
            await asyncio.sleep(hold_s)
            async with self.writer(wallet_id) as session:
                yield session

        return wait_then_write

    async def store_elsewhere(self, client_id: str, exchange_id: str) -> None:
        """Store the ID as an account reading of another process would."""
        async with self.case.rival.live_wallet_writer(self.gate._wallet_id) as session:
            store = LiveWalletStore(session, self.gate._wallet_id)
            await store.record_venue_order(client_id, exchange_id)
            await session.commit()


_BROKEN = MagicMock(side_effect=RuntimeError("down"))


@pytest.fixture
async def placements(wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch) -> _Placements:
    """Take one account snapshot and bind a gate whose alerts the test can count."""
    await wallet_case.observation("0")
    alerts = MagicMock()
    gate = replace(wallet_case.gate(), on_safety_issue=alerts)
    return _Placements(
        wallet_case, gate, alerts, monkeypatch, wallet_case.primary.live_wallet_writer
    )


def test_second_attempt_outlasts_an_account_reading() -> None:
    """The retry can't fail for the reason that fails the first attempt.

    Given: The bounds of the first attempt, of an account reading and of a reconciliation cycle.
    When: They are compared with the bound of the second attempt.
    Then: The second attempt outlasts two account readings and fits into the cycle.
    """
    retry_s = live_wallet_reconciliation._REMEMBER_RETRY_TIMEOUT_S
    assert live_wallet_reconciliation._REMEMBER_TIMEOUT_S == 5
    assert retry_s > 2 * live_wallet_reconciliation._VENUE_READ_TIMEOUT_S
    assert retry_s < executor_base._RECON_CYCLE_TIMEOUT_S / 2


async def test_busy_fence_at_the_placement_raises_no_alert(
    placements: _Placements, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An account reading that holds the fence only delays the order ID.

    Given: A fence that is held for longer than the placement may wait.
    When: An order is placed and the next refresh runs.
    Then: The placement keeps the ID without an alert, and the refresh waits and stores it.
    """
    monkeypatch.setattr(live_wallet_reconciliation, "_REMEMBER_TIMEOUT_S", 0.01)
    request = placements.case.request(0.2)

    exchange_id = await placements.place(request, placements.busy(0.2))

    assert placements.gate.pending_order_ids == {request.client_order_id: exchange_id}
    assert await placements.case.venue_id(request.client_order_id) is None
    await placements.gate.refresh()
    assert await placements.case.venue_id(request.client_order_id) == exchange_id
    assert placements.gate.pending_order_ids == {}
    placements.alerts.assert_not_called()


@pytest.mark.parametrize("state", ["missing", "stored_elsewhere", "unreadable"])
async def test_second_failure_alerts_unless_the_id_is_stored(
    placements: _Placements, monkeypatch: pytest.MonkeyPatch, state: str
) -> None:
    """Only an ID that is still missing after the second failure reaches the owner.

    Given: A fence that stays broken, and an ID that is missing, was stored by another path,
        or can't be looked up.
    When: Two refreshes run, and a third one after the fence works again.
    Then: A missing or unreadable ID alerts in each failing refresh and is stored at last. An
        ID that another path stored is forgotten without an alert.
    """
    request = placements.case.request(0.2)
    client_id = request.client_order_id
    exchange_id = await placements.place(request, _BROKEN)
    placements.alerts.assert_not_called()
    if state != "missing":
        await placements.store_elsewhere(client_id, exchange_id)
    with monkeypatch.context() as lookup:
        if state == "unreadable":
            lookup.setattr(placements.case.primary, "session", _BROKEN)
        await placements.gate.refresh()
        await placements.gate.refresh()

    alerted = state != "stored_elsewhere"
    assert placements.alerts.call_args_list == [((WalletSafetyIssue(client_id),),)] * (2 * alerted)
    assert placements.gate.pending_order_ids == ({client_id: exchange_id} if alerted else {})
    placements.use(placements.writer)
    await placements.gate.refresh()
    assert placements.gate.pending_order_ids == {}
    assert await placements.case.venue_id(client_id) == exchange_id
    assert placements.alerts.call_count == 2 * alerted


async def test_kept_ids_share_one_fence_and_one_bound(
    placements: _Placements, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Many kept IDs can't multiply the wait of a refresh.

    Given: Two placed orders whose IDs could not be stored, and a working fence.
    When: One refresh runs.
    Then: It stores both IDs in one fenced transaction under the long bound.
    """
    first, second = placements.case.request(0.1), await placements.case.other_buy(0.1)
    kept = {
        request.client_order_id: await placements.place(request, _BROKEN)
        for request in (first, second)
    }
    placements.use(placements.writer)
    store = KrakenWalletAdmission._store_order_ids
    calls: list[tuple[dict[str, str], float]] = []

    async def note(
        gate: KrakenWalletAdmission, order_ids: dict[str, str], timeout_s: float
    ) -> None:
        """Record what one fenced transaction is asked to store."""
        calls.append((dict(order_ids), timeout_s))
        await store(gate, order_ids, timeout_s)

    monkeypatch.setattr(KrakenWalletAdmission, "_store_order_ids", note)
    await placements.gate.refresh()
    await placements.gate.refresh()

    assert calls == [(kept, live_wallet_reconciliation._REMEMBER_RETRY_TIMEOUT_S)]
    for client_id, exchange_id in kept.items():
        assert await placements.case.venue_id(client_id) == exchange_id
    placements.alerts.assert_not_called()


async def test_kept_id_is_stored_after_a_credential_change(placements: _Placements) -> None:
    """The second attempt doesn't need the credential that placed the order.

    Given: A placed order whose ID could not be stored, and a credential that changed since.
    When: The executor with the old credential refreshes.
    Then: The ID is stored, and the only alert is the one about the credential.
    """
    request = placements.case.request(0.2)
    exchange_id = await placements.place(request, _BROKEN)
    placements.use(placements.writer)
    await wallet_admission_tests._rotate_credential(placements.case)

    await placements.gate.refresh()

    assert await placements.case.venue_id(request.client_order_id) == exchange_id
    assert placements.gate.pending_order_ids == {}
    assert placements.alerts.call_args_list == [((WalletSafetyIssue(),),)]


async def test_store_order_ids_acquires_orders_in_sorted_client_id_order(
    placements: _Placements, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep lock acquisition deterministic regardless of dict insertion order.

    Given: Two pending Kraken order IDs inserted in descending client_order_id order.
    When: _store_order_ids persists both IDs in one fenced transaction.
    Then: store.record_venue_order is called in ascending client_order_id order.
    """
    recorded: list[str] = []
    original = LiveWalletStore.record_venue_order

    async def spy(
        store: LiveWalletStore,
        client_id: str,
        exchange_id: str,
    ) -> None:
        """Record the client_order_id order seen by record_venue_order."""
        recorded.append(client_id)
        await original(store, client_id, exchange_id)

    monkeypatch.setattr(LiveWalletStore, "record_venue_order", spy)
    await placements.gate._store_order_ids(
        {"cid-z": "ex-z", "cid-a": "ex-a"},
        live_wallet_reconciliation._REMEMBER_RETRY_TIMEOUT_S,
    )
    assert recorded == ["cid-a", "cid-z"]


async def test_poison_pending_order_id_does_not_block_healthy_sibling(
    placements: _Placements, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One poison entry in pending_order_ids falls back cleanly so siblings commit.

    Given: Two pending Kraken order IDs where batch persistence fails and one ID
        persistently raises during per-order fallback while its sibling succeeds.
    When: A refresh runs.
    Then: The healthy sibling is persisted and cleared from pending_order_ids, while
        only the poison ID remains pending and raises WalletSafetyIssue.
    """
    first, second = placements.case.request(0.1), await placements.case.other_buy(0.1)
    healthy_cid, poison_cid = sorted([first.client_order_id, second.client_order_id])
    kept = {
        request.client_order_id: await placements.place(request, _BROKEN)
        for request in (first, second)
    }
    placements.use(placements.writer)
    real_store = KrakenWalletAdmission._store_order_ids

    async def flaky_store(
        gate: KrakenWalletAdmission, order_ids: dict[str, str], timeout_s: float
    ) -> None:
        """Fail any write containing the poison client_order_id."""
        if poison_cid in order_ids:
            raise RuntimeError("poison entry")
        await real_store(gate, order_ids, timeout_s)

    monkeypatch.setattr(KrakenWalletAdmission, "_store_order_ids", flaky_store)
    await placements.gate.refresh()

    assert await placements.case.venue_id(healthy_cid) == kept[healthy_cid]
    assert await placements.case.venue_id(poison_cid) is None
    assert placements.gate.pending_order_ids == {poison_cid: kept[poison_cid]}
    assert placements.alerts.call_args_list == [((WalletSafetyIssue(poison_cid),),)]


async def test_all_pending_order_ids_recover_individually_after_batch_failure(
    placements: _Placements, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When a batch write fails transiently and every per-order retry succeeds, clear all.

    Given: Two pending Kraken order IDs where the batch call fails but each single-order
        fallback succeeds.
    When: A refresh runs.
    Then: Both IDs persist, pending_order_ids is empty, and no WalletSafetyIssue fires.
    """
    first, second = placements.case.request(0.1), await placements.case.other_buy(0.1)
    kept = {
        request.client_order_id: await placements.place(request, _BROKEN)
        for request in (first, second)
    }
    placements.use(placements.writer)
    real_store = KrakenWalletAdmission._store_order_ids

    async def fail_batch_only(
        gate: KrakenWalletAdmission, order_ids: dict[str, str], timeout_s: float
    ) -> None:
        """Fail multi-order batches while allowing single-order fallback writes."""
        if len(order_ids) > 1:
            raise RuntimeError("transient batch failure")
        await real_store(gate, order_ids, timeout_s)

    monkeypatch.setattr(KrakenWalletAdmission, "_store_order_ids", fail_batch_only)
    await placements.gate.refresh()

    for client_id, exchange_id in kept.items():
        assert await placements.case.venue_id(client_id) == exchange_id
    assert placements.gate.pending_order_ids == {}
    placements.alerts.assert_not_called()
