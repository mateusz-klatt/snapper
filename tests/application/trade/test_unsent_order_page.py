"""An unsent Kraken order whose reservation can't be closed pages its owner once."""

import asyncio
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from types import SimpleNamespace
from typing import Literal
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from pydantic import ValidationError

from snapper.api.schemas.base import StrictDataSchema
from snapper.application.notify.live_wallet_paging import LIVE_WALLET_SAFETY_TOPIC
from snapper.application.notify.live_wallet_paging import LiveWalletSafetyPage
from snapper.application.notify.live_wallet_paging import _stalled_fill_alert
from snapper.application.notify.live_wallet_paging import build_wallet_safety_alert_rows
from snapper.application.trade.live_wallet_reconciliation import KrakenWalletAdmission
from snapper.data.live_wallet_fills import StalledWalletFill
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.i18n.catalog import resolve_alert_strings
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.messaging.executors import kraken as kraken_executor
from snapper.messaging.executors.base import PendingOrderState
from snapper.messaging.infrastructure.publisher import SequenceTracker
from tests.application.trade import test_live_wallet_admission as wallet_admission_tests
from tests.application.trade import test_unsent_kraken_order_rejection as unsent_tests
from tests.application.trade.test_live_wallet_admission import WalletCase
from tests.application.trade.test_unsent_kraken_order_rejection import _Outage

wallet_case = wallet_admission_tests.wallet_case
wallet_clock = wallet_admission_tests.wallet_clock

_TEN_MINUTES_S = 600.0


class _PageBeforeUnsent(StrictDataSchema[Literal["live_wallet_safety"]]):
    """The notice as a notify container reads it that is older than the unsent page."""

    type: Literal["live_wallet_safety"] = "live_wallet_safety"
    wallet_public_id: str
    revision: str
    client_order_id: str | None = None


@dataclass
class _Sweep:
    """The step for unsent orders on a clock that the test moves."""

    outage: _Outage
    monkeypatch: pytest.MonkeyPatch
    now_s: float = 1000.0

    async def dispatched(self, age_s: float = 200, *, pair: str = "BTC") -> ExchangeOrderRequest:
        """Commit one unsent order that left the outbox this long ago."""
        case = self.outage.case
        request = case.request(0.1) if pair == "BTC" else await case.other_buy(0.1, pair)
        await self.outage.dispatched(request, created_s=age_s, dispatched_s=age_s)
        return request

    def fail_query(self, patch: pytest.MonkeyPatch) -> None:
        """Make the read of the unsent orders fail, and with it the whole pass."""
        query = AsyncMock(side_effect=OSError("db"))
        patch.setattr(self.outage.case.primary, "get_unresolved_dispatched_commands", query)

    def fail_closures(self, patch: pytest.MonkeyPatch, error: Exception) -> None:
        """Make every closure fail on its own, so that the pass goes on."""
        patch.setattr(KrakenWalletAdmission, "close_unsent", AsyncMock(side_effect=error))

    async def hold_fence(self, patch: pytest.MonkeyPatch) -> None:
        """Let the first closure wait past the bound of the pass. The list is read before."""
        executor = self.outage.executor
        commands = await executor._aged_dispatched_commands()
        patch.setattr(executor, "_aged_dispatched_commands", AsyncMock(return_value=commands))
        patch.setattr(kraken_executor, "_END_UNSENT_TIMEOUT_S", 0.01)
        waiting = unsent_tests._wait_for_a_held_fence
        patch.setattr(KrakenWalletAdmission, "close_unsent", waiting)

    async def run(self, after_s: float = 0.0) -> list[str]:
        """Move the clock, run one pass and return the unsent orders it paged."""
        self.now_s += after_s
        executor = self.outage.executor
        self.outage.send.reset_mock()
        await executor._end_unsent_orders()
        await asyncio.gather(*executor._portfolio_drift_notification_tasks)
        pages = [
            call.args[1]
            for call in self.outage.send.await_args_list
            if call.args[0] == LIVE_WALLET_SAFETY_TOPIC
        ]
        assert all(page.unsent for page in pages if page.client_order_id is not None)
        assert not any(page.unsent for page in pages if page.client_order_id is None)
        return [page.client_order_id for page in pages if page.unsent]

    def timed(self) -> set[str]:
        """Return the orders whose failing closure the executor remembers."""
        return set(self.outage.executor._unsent_closure_failing_since)


@pytest.fixture
async def sweep(wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch) -> _Sweep:
    """Run the real executor without Kraken, with a publisher that can carry a page."""
    outage = await unsent_tests._take_kraken_down(wallet_case, monkeypatch)
    outage.executor.msg_publisher = MagicMock(tracker=SequenceTracker(), send=outage.send)
    case = _Sweep(outage, monkeypatch)
    clock = SimpleNamespace(monotonic=lambda: case.now_s)
    monkeypatch.setattr(kraken_executor, "time", clock)
    return case


async def test_closure_that_keeps_failing_pages_after_more_than_ten_minutes(
    sweep: _Sweep,
) -> None:
    """The owner hears about an unsent order that can't be ended, and not before.

    Given: An unsent order whose closure fails in every pass.
    When: Passes run at the start, after exactly 10 minutes and later, and one after a repair.
    Then: Only the passes after more than 10 minutes page the order. The repaired pass ends
        the order and forgets it.
    """
    request = await sweep.dispatched()
    with sweep.monkeypatch.context() as failing:
        sweep.fail_closures(failing, ValueError("no active live Kraken wallet"))
        assert await sweep.run() == []
        assert await sweep.run(_TEN_MINUTES_S) == []
        assert await sweep.run(1) == [request.client_order_id]
        assert await sweep.run(60) == [request.client_order_id]

    assert await sweep.run(60) == []
    assert sweep.timed() == set()
    assert await sweep.outage.rejections(request) == [unsent_tests._NEVER_SENT]


@pytest.mark.parametrize("closure_fails", [False, True])
async def test_claimed_order_is_never_paged(sweep: _Sweep, closure_fails: bool) -> None:
    """An order that was claimed for sending is not an unsent order.

    Given: A dispatched order with a send claim, whose closure answers or keeps failing.
    When: Passes run for more than 10 minutes.
    Then: Nobody is paged, and the executor doesn't remember the order.
    """
    case = sweep.outage.case
    request = await sweep.dispatched()
    case.venue.failing.clear()
    case.venue.create_order.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        await case.gate().submit(request)
    if closure_fails:
        sweep.fail_closures(sweep.monkeypatch, OSError("db"))

    assert await sweep.run() == []
    assert sweep.timed() == ({request.client_order_id} if closure_fails else set())
    assert await sweep.run(_TEN_MINUTES_S + 1) == []
    assert sweep.timed() == set()
    assert await case.facts(request.client_order_id) == {"started"}


@pytest.mark.parametrize("failure", ["query", "held_fence_of_another_order"])
async def test_failed_pass_keeps_the_time_of_a_failing_order(sweep: _Sweep, failure: str) -> None:
    """A pass that fails as a whole says nothing about one order.

    Given: An order whose closure failed, and a later pass that fails before it reaches it.
    When: The closure fails again more than 10 minutes after its first failure.
    Then: The order is paged, so the failed pass neither started nor restarted its time.
    """
    request = await sweep.dispatched()
    close = KrakenWalletAdmission.close_unsent

    async def fail_the_order(gate: KrakenWalletAdmission, client_id: str) -> bool:
        """Fail only the closure of the order under test."""
        if client_id == request.client_order_id:
            raise OSError("db")
        return await close(gate, client_id)

    sweep.monkeypatch.setattr(KrakenWalletAdmission, "close_unsent", fail_the_order)
    with sweep.monkeypatch.context() as whole:
        sweep.fail_query(whole)
        assert await sweep.run() == []
        assert sweep.timed() == set()
    assert await sweep.run() == []
    assert sweep.timed() == {request.client_order_id}
    with sweep.monkeypatch.context() as whole:
        if failure == "query":
            sweep.fail_query(whole)
            waited = set()
        else:
            waited = {(await sweep.dispatched(400, pair="ETH")).client_order_id}
            await sweep.hold_fence(whole)
        assert await sweep.run(300) == []
    assert sweep.timed() == {request.client_order_id} | waited

    assert await sweep.run(301) == [request.client_order_id]


async def test_held_fence_times_only_the_order_that_waited(sweep: _Sweep) -> None:
    """A pass that its bound ends still knows which closure was waiting.

    Given: Two unsent orders and a wallet fence that stays held.
    When: Passes run for more than 10 minutes.
    Then: Only the order whose closure waited is remembered and paged.
    """
    older, younger = await sweep.dispatched(300), await sweep.dispatched(pair="ETH")
    await sweep.hold_fence(sweep.monkeypatch)

    assert await sweep.run() == []
    assert sweep.timed() == {older.client_order_id}
    assert await sweep.run(_TEN_MINUTES_S + 1) == [older.client_order_id]
    assert await sweep.outage.case.facts(younger.client_order_id) == set()


@pytest.mark.parametrize("gone", ["unlisted", "tracked_by_a_frame"])
async def test_order_that_the_step_no_longer_handles_is_forgotten(sweep: _Sweep, gone: str) -> None:
    """The memory of failing closures doesn't grow, and an old failure doesn't count later.

    Given: An order whose closure failed once.
    When: A pass no longer lists the order, or finds it tracked by its frame.
    Then: The order is forgotten at once. A failure 10 minutes later starts the time again.
    """
    request = await sweep.dispatched()
    executor = sweep.outage.executor
    sweep.fail_closures(sweep.monkeypatch, OSError("db"))
    assert await sweep.run() == []
    commands = await executor._aged_dispatched_commands()
    with sweep.monkeypatch.context() as other:
        if gone == "unlisted":
            other.setattr(executor, "_aged_dispatched_commands", AsyncMock(return_value=[]))
        else:
            frame = await sweep.outage.frame(request)
            other.setitem(
                executor.pending_orders, request.client_order_id, PendingOrderState(request=frame)
            )
        assert await sweep.run(60) == []
        assert sweep.timed() == set()

    assert [row["client_order_id"] for row in commands] == [request.client_order_id]
    assert await sweep.run(_TEN_MINUTES_S) == []
    assert sweep.timed() == {request.client_order_id}


async def test_order_that_its_frame_holds_is_not_paged(sweep: _Sweep) -> None:
    """An order that a frame may be sending is not called unsent.

    Given: An order whose closure failed once.
    When: More than 10 minutes later its frame holds it, while the unsent orders can't be listed.
    Then: The order is paged only after the frame has let go of it.
    """
    request = await sweep.dispatched()
    pending = sweep.outage.executor.pending_orders
    frame = PendingOrderState(request=await sweep.outage.frame(request))
    sweep.fail_closures(sweep.monkeypatch, OSError("db"))
    assert await sweep.run() == []
    with sweep.monkeypatch.context() as held:
        sweep.fail_query(held)
        held.setitem(pending, request.client_order_id, frame)
        assert await sweep.run(_TEN_MINUTES_S + 1) == []
    assert sweep.timed() == {request.client_order_id}

    assert await sweep.run(60) == [request.client_order_id]


async def test_unreadable_ledger_pages_nobody_and_keeps_the_time(sweep: _Sweep) -> None:
    """Without a look at the ledger nobody can say that the order was never sent.

    Given: An order whose closure failed for more than 10 minutes.
    When: The ledger can't be read in one pass and can be read in the next.
    Then: Only the second pass pages the order.
    """
    request = await sweep.dispatched()
    sweep.fail_closures(sweep.monkeypatch, OSError("db"))
    assert await sweep.run() == []
    with sweep.monkeypatch.context() as unreadable:
        unreadable.setattr(LiveWalletStore, "never_sent", AsyncMock(side_effect=OSError("db")))
        assert await sweep.run(_TEN_MINUTES_S + 1) == []
    assert sweep.timed() == {request.client_order_id}

    assert await sweep.run(60) == [request.client_order_id]


async def test_executor_without_its_credential_pages_the_blocked_order(sweep: _Sweep) -> None:
    """An executor that may not close anything still tells which order is stuck.

    Given: An unsent order and an executor that lost its credential.
    When: Passes run for more than 10 minutes.
    Then: The order is paged, next to the notice about the credential.
    """
    request = await sweep.dispatched()
    sweep.outage.executor._credential_version = None

    assert await sweep.run() == []
    assert await sweep.run(_TEN_MINUTES_S + 1) == [request.client_order_id]


@pytest.mark.parametrize("closures_fail_later", [False, True])
async def test_order_whose_share_is_free_is_not_paged(
    sweep: _Sweep, closures_fail_later: bool
) -> None:
    """Only a blocked share of the wallet is the subject of this page.

    Given: An unsent order whose reservation closes, but whose rejection is never published.
    When: Passes run for more than 10 minutes while the order stays unresolved. The later
        closures answer again, or all of them fail.
    Then: Nobody is paged, because the order no longer uses room in the wallet.
    """
    request = await sweep.dispatched()
    executor = sweep.outage.executor
    sweep.monkeypatch.setattr(executor, "_publish_order_status", AsyncMock(return_value=False))

    assert await sweep.run() == []
    if closures_fail_later:
        sweep.fail_closures(sweep.monkeypatch, OSError("db"))
    assert await sweep.run(60) == []
    assert sweep.timed() == ({request.client_order_id} if closures_fail_later else set())
    assert await sweep.run(_TEN_MINUTES_S + 1) == []
    assert sweep.timed() == set()
    assert await sweep.outage.case.facts(request.client_order_id) == {"closed"}
    assert await sweep.outage.rejections(request) == []


def _notice(client_order_id: str | None, *, unsent: bool) -> LiveWalletSafetyPage:
    """Build one notice as the executor publishes it."""
    return LiveWalletSafetyPage(
        sequence_id=1,
        public_id=str(uuid7()),
        timestamp=datetime.now(UTC),
        session_id=str(uuid7()),
        wallet_public_id=str(uuid7()),
        revision="revision",
        client_order_id=client_order_id,
        unsent=unsent,
    )


async def test_unsent_page_has_its_own_text_and_identity(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The owner reads what is wrong and what to do, once per order.

    Given: A notice about an unsent order and one about the unstored ID of the same order.
    When: Notify builds the alerts for one recipient.
    Then: The unsent alert names the order, the blocked share and the remedy, and its
        identity differs from the other alert's.
    """
    repo = wallet_case.primary
    monkeypatch.setattr(repo, "list_users_with_permission", AsyncMock(return_value=["user-1"]))
    notice = _notice("order-1", unsent=True)

    [unsent] = await build_wallet_safety_alert_rows(repo, notice)
    [unstored] = await build_wallet_safety_alert_rows(repo, _notice("order-1", unsent=False))
    [credential] = await build_wallet_safety_alert_rows(repo, _notice(None, unsent=False))

    assert unsent["title"] == "Unsent Kraken order still blocks wallet room"
    for part in ("order-1", "never sent", "more than 10 minutes", "live-wallet-release"):
        assert part in unsent["body"]
    assert unsent["dedup_key"] == "live_wallet_unsent.order-1"
    assert unstored["dedup_key"] == "live_wallet_order_id.order-1"
    assert unsent["is_safety_critical"] and unsent["alert_type"] == "order_unknown"
    assert unsent["payload"] == {
        "live_wallet_public_id": notice.wallet_public_id,
        "body_suppressed": False,
        "client_order_id": "order-1",
        "deep_link_path": "/orders/order-1",
        "title_loc_key": "alerts.title.live_wallet_unsent_order",
        "body_loc_key": "alerts.body.live_wallet_unsent_order",
        "body_loc_args": ["order-1"],
    }
    assert unstored["title"] == "Kraken order ID could not be stored"
    stalled = _stalled_fill_alert(
        StalledWalletFill(
            wallet_id=notice.wallet_public_id,
            client_id="order-2",
            instrument="BTC-EUR",
            reported_at=datetime(2026, 12, 27, 12, 0, tzinfo=UTC),
        ),
        "user-1",
    )
    for row in (unsent, unstored, credential, stalled):
        assert resolve_alert_strings(
            payload=row["payload"],
            fallback_title=row["title"],
            fallback_body=row["body"],
            user_language="en",
        ) == (row["title"], row["body"])
        pl_title, pl_body = resolve_alert_strings(
            payload=row["payload"],
            fallback_title=row["title"],
            fallback_body=row["body"],
            user_language="pl",
        )
        assert pl_title != row["title"]
        assert pl_body != row["body"]


@pytest.mark.parametrize("client_order_id", [None, "order-1"])
def test_older_notify_reads_the_older_notices_and_drops_the_new_one(
    client_order_id: str | None,
) -> None:
    """A notify container from before this page can't mistake it for another one.

    Given: The notices of the new executor, and the schema of an older notify.
    When: The older schema reads them from the wire.
    Then: It reads the credential and order ID notices as before and refuses the unsent one.
    """
    older = _notice(client_order_id, unsent=False).publish_to(LIVE_WALLET_SAFETY_TOPIC)
    newer = _notice("order-1", unsent=True).publish_to(LIVE_WALLET_SAFETY_TOPIC)

    assert _PageBeforeUnsent.model_validate_json(older).client_order_id == client_order_id
    assert b"unsent" not in older
    assert not LiveWalletSafetyPage.model_validate_json(older).unsent
    assert LiveWalletSafetyPage.model_validate_json(newer).unsent
    with pytest.raises(ValidationError, match="unsent"):
        _PageBeforeUnsent.model_validate_json(newer)
