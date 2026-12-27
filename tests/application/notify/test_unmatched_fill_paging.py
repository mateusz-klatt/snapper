"""Page the owners when a live fill matches no order and is dropped (snapper#969)."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
import zmq
from sqlalchemy import select

from snapper.application.notify.unmatched_fill_paging import UNMATCHED_FILL_TOPIC
from snapper.application.notify.unmatched_fill_paging import UnmatchedFillPage
from snapper.application.notify.unmatched_fill_paging import build_unmatched_fill_alert_rows
from snapper.core.types import TradeSideEnum
from snapper.data.models import AlertEvent
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import AlertDeliveryInsertRow
from snapper.data.repository_types import AlertEventInsertRow
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import ExecType
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.messaging.executors import base as executor_base
from snapper.messaging.executors.base import PendingOrderState
from snapper.messaging.executors.kraken import KrakenOrderExecutor
from snapper.messaging.executors.paper import PaperOrderExecutor
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from tests.application.notify.test_recovery_refusal_paging import ADMIN
from tests.application.notify.test_recovery_refusal_paging import OWNER
from tests.application.notify.test_recovery_refusal_paging import WALLET
from tests.application.notify.test_recovery_refusal_paging import _seed_owners
from tests.application.notify.test_sidecar import _make_sidecar
from tests.messaging.executors.test_executor_base import make_order
from tests.messaging.executors.test_executor_reconciliation import _make_order_snapshot

ORDER = "OQCLML-BW3P3-BUCMWZ"
PAIR = "BTC-EUR"


def _report(
    kind: ExecType,
    exec_id: str | None = None,
    quantity: float | None = None,
    cum_qty: float | None = None,
) -> ExecutionUpdate:
    """Build a report about a sale as Kraken's private stream sends it."""
    return ExecutionUpdate(
        order_id=ORDER,
        exec_type=kind,
        symbol=PAIR,
        side=OrderSideEnum.SELL,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        order_status=ExchangeOrderStatusEnum.OPEN,
        timestamp=datetime.now(UTC),
        exec_id=exec_id,
        last_qty=quantity,
        last_price=None if quantity is None else 75000.0,
        cum_qty=cum_qty,
    )


class _Desk:
    """An executor and a notifier on one real database, with a bus between them."""

    def __init__(self, repo: SQLAlchemyRepository) -> None:
        self.repo = repo
        self.sidecar, _apns = _make_sidecar(repo)
        self.send = AsyncMock(side_effect=self.carry)
        self.flags: set[int] = set()
        self.executor: KrakenOrderExecutor | PaperOrderExecutor
        self.start(KrakenOrderExecutor)

    def start(self, kind: type[KrakenOrderExecutor] | type[PaperOrderExecutor]) -> None:
        """Start an executor that remembers nothing."""
        self.executor = kind(wallet_public_id=WALLET)
        self.executor.running = True
        self.executor.repository = self.repo
        self.executor.msg_publisher = MagicMock(
            spec=MessagePublisher, tracker=SequenceTracker(), send=self.send
        )

    async def carry(self, topic: str, page: UnmatchedFillPage, *, flags: int = 0) -> None:
        """Hand a notice to the notifier as the bus would. Other messages go nowhere."""
        if topic == UNMATCHED_FILL_TOPIC:
            self.flags.add(flags)
            await self.sidecar._dispatch(topic, page.publish_to(topic), datetime.now(UTC))

    def expire(self) -> None:
        """Let the time of every waiting report run out."""
        self.executor.orphan_ttl_seconds = -1.0
        self.executor._cleanup_expired_orphans()
        self.executor.orphan_ttl_seconds = 5.0
        assert self.executor.orphaned_executions == {}

    async def drop(self, *reports: ExecutionUpdate) -> None:
        """Receive reports that find no order, and wait until all notices are out."""
        for report in reports:
            await self.executor._process_execution(report)
        assert len(self.executor.orphaned_executions[ORDER]) == len(reports)
        self.expire()
        await asyncio.gather(*self.executor._portfolio_drift_notification_tasks)

    async def alerts(self) -> list[AlertEvent]:
        """Read every stored alert, oldest first."""
        async with self.repo.session() as session:
            return list(await session.scalars(select(AlertEvent).order_by(AlertEvent.id)))


@pytest.fixture
async def desk(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_Desk]:
    """Provide a live executor and a notifier with real users, and no pause between notices.

    The executor catches every error of the bus. So the check that no notice may wait for
    the broker stands here, where a wrong flag is heard.
    """
    monkeypatch.setattr(executor_base, "_UNMATCHED_FILL_NOTICE_PAUSES_S", (0.0, 0.0, 0.0))
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'alerts.db'}")
    await repo.create_all()
    await _seed_owners(repo)
    desk = _Desk(repo)
    try:
        yield desk
        assert desk.flags <= {zmq.NOBLOCK}
    finally:
        await repo.engine.dispose()


async def test_dropped_fill_alerts_each_recipient_once(desk: _Desk) -> None:
    """Tell the wallet's owner and the admin once that a fill has no order.

    Given: A live executor that gets the acceptance and two trades of an order that it doesn't
        know, one of the trades twice.
    When: Their time runs out, a third trade of the order follows, and a restarted executor
        drops the first one again.
    Then: The owner and the admin each have one alert that names the pair, the side and the
        sum. The owner of another wallet has none.
    """
    first = _report("trade", "T-1", 0.00004)
    await desk.drop(_report("pending_new"), first, _report("trade", "T-2", 0.00002), first)
    assert desk.send.await_count == 3
    await desk.drop(_report("trade", "T-3", 1.0))
    desk.start(KrakenOrderExecutor)
    await desk.drop(first)
    assert desk.send.await_count == 9
    alerts = await desk.alerts()
    assert [alert.user_public_id for alert in alerts] == [ADMIN, OWNER]
    for alert in alerts:
        assert alert.title == "Kraken filled an unknown order"
        assert alert.body == (
            "Kraken sold 0.00006 BTC-EUR in order OQCLML-BW3P3-BUCMWZ (wallet aabbccddeeff),"
            " which Snapper doesn't know. When this was sent, Snapper's position did not contain"
            " the fill. It may still be booked later. If nobody traded directly on Kraken,"
            " compare the position with Kraken: an order that Snapper reported as rejected may"
            " have been filled. Later fills of this order send no new alert."
        )
        assert (alert.alert_type, alert.priority) == ("order_unknown", "high")
        assert alert.is_safety_critical is True
        assert (alert.operator_public_id, alert.wallet_public_id) == (None, None)
        assert alert.payload == {
            "deep_link_path": "/portfolio/accounts",
            "live_wallet_public_id": WALLET,
            "exchange_order_id": ORDER,
            "body_suppressed": False,
        }


@pytest.mark.parametrize("is_checked", [True, False], ids=["checked", "unchecked"])
async def test_longest_text_fits_the_alert_table(desk: _Desk, is_checked: bool) -> None:
    """Keep the alert storable on PostgreSQL, which refuses a longer text.

    Given: A purchase on the venue with the longest name, order ID and pair, which the
        executor could or could not look up.
    When: Its alert is built.
    Then: The text says "bought" and stays within the columns of the alert table.
    """
    page = UnmatchedFillPage(
        sequence_id=1,
        public_id=str(uuid7()),
        timestamp=datetime.now(UTC),
        session_id=str(uuid7()),
        wallet_public_id=WALLET,
        exchange="kraken_equities",
        exchange_order_id=str(uuid7()),
        instrument="FARTCOIN-USD-PERP",
        side=TradeSideEnum.BUY,
        quantity="123456789.12345678",
        is_checked=is_checked,
    )
    row = (await build_unmatched_fill_alert_rows(desk.repo, page, datetime.now(UTC)))[0]
    assert row["body"].startswith("Kraken Equities bought 123456789.12345678 FARTCOIN-USD-PERP in")
    for column in ("title", "body", "dedup_key", "thread_key"):
        text = row[column]
        assert text is not None
        assert len(text) <= AlertEvent.__table__.c[column].type.length


@pytest.mark.parametrize(
    ("kind", "report"),
    [
        (KrakenOrderExecutor, _report("pending_new")),
        (KrakenOrderExecutor, _report("new")),
        (KrakenOrderExecutor, _report("canceled", quantity=0.00004)),
        (KrakenOrderExecutor, _report("filled", quantity=0.00006)),
        (KrakenOrderExecutor, _report("trade", "T-1", cum_qty=0.00006)),
        (KrakenOrderExecutor, _report("trade", "T-1", 0.0, cum_qty=0.00006)),
        (PaperOrderExecutor, _report("trade", "T-1", 0.00006)),
    ],
    ids=["pending", "accepted", "canceled", "completed", "no-quantity", "zero", "paper"],
)
async def test_report_without_a_live_fill_stays_silent(
    desk: _Desk,
    kind: type[KrakenOrderExecutor] | type[PaperOrderExecutor],
    report: ExecutionUpdate,
) -> None:
    """Send nothing when no real money has moved.

    Given: A live executor with a report that contains no new trade, or a paper executor with
        a trade.
    When: The report finds no order in time.
    Then: It is dropped and counted as before, and nobody gets a notice.
    """
    desk.start(kind)
    await desk.drop(report)
    assert desk.executor.orphan_drop_count == 1
    desk.send.assert_not_awaited()
    assert await desk.alerts() == []


@pytest.mark.parametrize("corrected", [False, True], ids=["own-id", "reconciled"])
async def test_fill_that_is_already_booked_stays_silent(desk: _Desk, corrected: bool) -> None:
    """Recognize a fill of an order that Snapper has just finished.

    Given: An order that ended after its fill was booked, from the venue's report or from an
        order snapshot, which has no execution ID of the venue.
    When: The venue's report of the fill arrives after the end and finds no order.
    Then: Nobody gets an alert.
    """
    executor = desk.executor
    request = make_order(exchange="kraken", instrument=PAIR, side="sell", quantity=0.00006)
    pending = PendingOrderState(request=request, exchange_order_id=ORDER)
    executor.pending_orders["c1"] = pending
    executor.client_by_exchange[ORDER] = "c1"
    fill = _report("trade", "T-1", 0.00006)
    snapshot = _make_order_snapshot(ORDER, filled=0.00006)
    correction = executor._build_corrective_fill(ORDER, pending, snapshot, 0.00006, 75000.0, None)
    await executor._process_execution(correction if corrected else fill)
    assert pending.last_recorded_cum_qty == 0.00006
    executor.pending_orders.clear()
    executor.client_by_exchange.clear()
    await desk.drop(fill)
    assert UNMATCHED_FILL_TOPIC not in [call.args[0] for call in desk.send.await_args_list]
    assert await desk.alerts() == []


async def test_only_the_missing_part_of_an_order_is_reported(desk: _Desk) -> None:
    """Name the quantity that the position lacks, not what is already booked.

    Given: Two trades of one order, of which Snapper has booked the first.
    When: The reports of both are dropped.
    Then: The alert names the quantity of the second.
    """
    await desk.executor._record_venue_event(
        {
            "event_type": "fill_observed",
            "exchange_name": "kraken",
            "instrument": PAIR,
            "exchange_order_id": ORDER,
            "exec_id": "T-1",
            "fill_size": 0.00004,
        }
    )
    await desk.drop(_report("trade", "T-1", 0.00004), _report("trade", "T-2", 0.00000002))
    bodies = [alert.body for alert in await desk.alerts()]
    assert len(bodies) == 2
    assert all(body.startswith("Kraken sold 0.00000002 BTC-EUR in order") for body in bodies)


@pytest.mark.parametrize(
    ("reports", "quantity", "is_checked"),
    [
        ([("T-2", 0.00002)], "0.00002", True),
        ([(None, 0.00002)], "0.00002", False),
        ([("T-2", 0.00002), (None, 0.00001)], "0.00003", False),
        ([("T-1", 0.00004), ("T-2", 0.00002)], "0.00002", True),
    ],
    ids=["with-id", "without-id", "both", "one-is-booked"],
)
async def test_fill_without_an_id_does_not_count_as_checked(
    desk: _Desk,
    monkeypatch: pytest.MonkeyPatch,
    reports: list[tuple[str | None, float]],
    quantity: str,
    is_checked: bool,
) -> None:
    """Don't claim that the position lacks a fill that nobody could look for.

    Given: A booked fill, and reports of an unknown order, some without an execution ID.
    When: The reports are dropped.
    Then: The alert says that the position lacks them only if each of them has an ID.
    """
    monkeypatch.setattr(desk.repo, "get_fill_exec_ids_for_shard", AsyncMock(return_value={"T-1"}))
    await desk.drop(*(_report("trade", name, size) for name, size in reports))
    alerts = await desk.alerts()
    text = "did not contain the fill" if is_checked else "could not check whether"
    assert len(alerts) == 2
    assert all(alert.body.startswith(f"Kraken sold {quantity} BTC-EUR") for alert in alerts)
    assert all(text in alert.body for alert in alerts)


async def test_later_fills_join_the_notice_of_their_order(desk: _Desk) -> None:
    """Send one notice for an order, however many of its fills are dropped.

    Given: The first notice about an order, which waits for the broker.
    When: Two more fills of the order are dropped one after the other, both without an
        execution ID.
    Then: No further notice is queued, and the next copies name the sum of all three.
    """
    answer = asyncio.Event()

    async def wait(topic: str, page: UnmatchedFillPage, *, flags: int) -> None:
        """Hold every notice until the broker answers."""
        await answer.wait()
        await desk.carry(topic, page, flags=flags)

    desk.send.side_effect = wait
    executor = desk.executor
    await executor._process_execution(_report("trade", "T-1", 0.00004))
    desk.expire()
    async with asyncio.timeout(5):
        while desk.send.await_count == 0:
            await asyncio.sleep(0.01)
    for _ in range(2):
        await executor._process_execution(_report("trade", None, 0.00001))
        desk.expire()
    assert len(executor._portfolio_drift_notification_tasks) == 1
    answer.set()
    await asyncio.gather(*executor._portfolio_drift_notification_tasks)
    pages = [call.args[1] for call in desk.send.await_args_list]
    assert [page.quantity for page in pages] == ["0.00004", "0.00006", "0.00006"]
    assert [alert.user_public_id for alert in await desk.alerts()] == [ADMIN, OWNER]


async def test_unknown_orders_are_looked_up_one_after_the_other(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Leave the connections of the database to the fills that are being booked.

    Given: A read of the booked fills that takes a moment.
    When: Fills of five unknown orders are dropped at the same time.
    Then: No two reads overlap, and the owner and the admin have an alert for every order.
    """
    running = 0
    overlaps = 0

    async def read(shard_key: str) -> set[str]:
        """Count reads that begin before the last one has ended."""
        nonlocal running, overlaps
        overlaps += running
        running += 1
        await asyncio.sleep(0)
        running -= 1
        return set()

    monkeypatch.setattr(desk.repo, "get_fill_exec_ids_for_shard", read)
    for number in range(5):
        report = replace(_report("trade", f"T-{number}", 0.00001), order_id=f"O-{number}")
        await desk.executor._process_execution(report)
    desk.expire()
    await asyncio.gather(*desk.executor._portfolio_drift_notification_tasks)
    assert overlaps == 0
    assert len(await desk.alerts()) == 10


async def test_waiting_for_another_order_is_no_failed_read(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Send no false alert when many reports of booked fills arrive at once.

    Given: A booked fill, and a read for another order that takes longer than one may take.
    When: The report of the booked fill is dropped in the meantime.
    Then: It waits for its turn, finds the fill, and nobody gets a notice.
    """
    monkeypatch.setattr(executor_base, "_UNMATCHED_FILL_READ_TIMEOUT_S", 0.01)
    booked = AsyncMock(return_value={"T-1"})
    monkeypatch.setattr(desk.repo, "get_fill_exec_ids_for_shard", booked)
    async with desk.executor._unmatched_fill_read_lock:
        await desk.executor._process_execution(_report("trade", "T-1", 0.00006))
        desk.expire()
        await asyncio.sleep(0.05)
        booked.assert_not_awaited()
    await asyncio.gather(*desk.executor._portfolio_drift_notification_tasks)
    booked.assert_awaited_once()
    desk.send.assert_not_awaited()


@pytest.mark.parametrize("is_named_later", [False, True], ids=["never", "later"])
async def test_report_without_a_pair_is_not_looked_up_in_a_wrong_market(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch, is_named_later: bool
) -> None:
    """Say that the pair is unknown instead of looking for the fill where it can't be.

    Given: A fill whose report names no pair, alone or followed by one that names it.
    When: The reports are dropped.
    Then: Without a pair nothing is read, and the alert says so. With one the fills are
        looked up in its market.
    """
    read = AsyncMock(return_value=set())
    monkeypatch.setattr(desk.repo, "get_fill_exec_ids_for_shard", read)
    reports = [replace(_report("trade", "T-1", 0.00004), symbol="")]
    if is_named_later:
        reports.append(_report("trade", "T-2", 0.00002))
    await desk.drop(*reports)
    alerts = await desk.alerts()
    assert len(alerts) == 2
    text = (
        ("Kraken sold 0.00006 BTC-EUR in order", "did not contain the fill")
        if is_named_later
        else ("Kraken sold 0.00004 of an unknown pair in order", "could not check whether")
    )
    assert all(part in alert.body for alert in alerts for part in text)
    assert read.await_count == (3 if is_named_later else 0)
    assert all(PAIR in call.args[0] for call in read.await_args_list)


async def test_stopping_executor_leaves_no_notice_behind(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cancel a notice that nobody can send any more, and report its order after a restart.

    Given: A report that expires after the stopping executor has drained its notices.
    When: The executor has stopped, and the same instance gets the report again.
    Then: The late notice was cancelled before it was sent, and the second one arrives.
    """
    executor = desk.executor
    publisher = executor.msg_publisher
    drain = executor._close_and_drain_portfolio_reconciliation
    late: list[asyncio.Task[None]] = []

    async def drain_too_early() -> None:
        """Let the report expire when the drain is over."""
        await drain()
        desk.expire()
        late.extend(executor._portfolio_drift_notification_tasks)

    monkeypatch.setattr(executor, "_close_and_drain_portfolio_reconciliation", drain_too_early)
    await executor._process_execution(_report("trade", "T-1", 0.00006))
    await executor.stop()
    await asyncio.gather(*late, return_exceptions=True)
    assert [notice.cancelled() for notice in late] == [True]
    desk.send.assert_not_awaited()
    executor.msg_publisher = publisher
    await desk.drop(_report("trade", "T-1", 0.00006))
    assert [alert.user_public_id for alert in await desk.alerts()] == [ADMIN, OWNER]


@pytest.mark.parametrize("fault", ["raises", "hangs", "missing"])
async def test_unreadable_database_does_not_hide_a_fill(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    """Prefer an alert too many over a wrong position that nobody knows about.

    Given: A read of the booked fills that fails or never ends, or no repository.
    When: A fill without an order is dropped.
    Then: The alert goes out, and it says like the log that the fill could not be checked.
    """

    async def read(shard_key: str) -> set[str]:
        """Fail, or never answer."""
        if fault == "raises":
            raise OSError("database is gone")
        await asyncio.Event().wait()
        return {"T-1"}

    if fault == "missing":
        desk.executor.repository = None
    warning = MagicMock()
    monkeypatch.setattr(executor_base.logger, "warning", warning)
    monkeypatch.setattr(executor_base, "_UNMATCHED_FILL_READ_TIMEOUT_S", 0.01)
    monkeypatch.setattr(desk.repo, "get_fill_exec_ids_for_shard", read)
    await desk.drop(_report("trade", "T-1", 0.00006))
    alerts = await desk.alerts()
    assert [alert.user_public_id for alert in alerts] == [ADMIN, OWNER]
    unchecked = "Snapper could not check whether its position contains the fill. If nobody"
    assert all(unchecked in alert.body for alert in alerts)
    assert f"Could not check whether the dropped fill of {ORDER}" in warning.call_args.args[0]


async def test_executor_goes_on_while_the_broker_does_not_answer(desk: _Desk) -> None:
    """Never let the trading path wait for a notice, or fail with it.

    Given: A broker that keeps the first notice waiting and then refuses it.
    When: A fill is dropped, and the next report arrives in the meantime.
    Then: The executor has handled both before the broker answers, the refusal ends nothing,
        and the next copy of the notice brings the alert.
    """
    answer = asyncio.Event()

    async def refuse_once(topic: str, page: UnmatchedFillPage, *, flags: int) -> None:
        """Hold the first notice, refuse it, and carry the others."""
        if desk.send.await_count == 1:
            await answer.wait()
            raise zmq.Again
        await desk.carry(topic, page, flags=flags)

    desk.send.side_effect = refuse_once
    await desk.executor._process_execution(_report("trade", "T-1", 0.00006))
    desk.expire()
    async with asyncio.timeout(5):
        while desk.send.await_count == 0:
            await asyncio.sleep(0.01)
    await desk.executor._process_execution(_report("pending_new"))
    assert len(desk.executor.orphaned_executions[ORDER]) == 1
    assert await desk.alerts() == []
    answer.set()
    await asyncio.gather(*desk.executor._portfolio_drift_notification_tasks)
    assert [alert.user_public_id for alert in await desk.alerts()] == [ADMIN, OWNER]


async def test_next_notice_repairs_a_failure_of_the_notifier(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Page everybody although the notifier fails twice.

    Given: A malformed notice, a first notice whose recipients can't be read, and a second one
        whose first alert can't be stored.
    When: The executor sends all three copies of its notice.
    Then: The notifier survives, and the owner and the admin each have one alert.
    """
    insert = desk.repo.insert_alert_event_if_dedup_absent
    find = desk.repo.list_users_with_permission

    async def store(row: AlertEventInsertRow, pushes: list[AlertDeliveryInsertRow]) -> str | None:
        """Fail the first alert write through all retries so the next notice repairs it."""
        if write.await_count <= 3:
            raise OSError("database is gone")
        return await insert(row, pushes)

    async def resolve(permission: str) -> list[str]:
        """Fail the first read."""
        if users.await_count == 1:
            raise OSError("database is gone")
        return await find(permission)

    write = AsyncMock(side_effect=store)
    users = AsyncMock(side_effect=resolve)
    monkeypatch.setattr(
        "snapper.application.notify.sidecar._DISPATCH_OUTAGE_RETRY_DELAYS_S", (0.0, 0.0)
    )
    monkeypatch.setattr(desk.repo, "insert_alert_event_if_dedup_absent", write)
    monkeypatch.setattr(desk.repo, "list_users_with_permission", users)
    await desk.sidecar._dispatch(UNMATCHED_FILL_TOPIC, b"{}", datetime.now(UTC))
    await desk.drop(_report("trade", "T-1", 0.00006))
    assert [alert.user_public_id for alert in await desk.alerts()] == [OWNER, ADMIN]
