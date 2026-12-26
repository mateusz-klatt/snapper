"""Keep a Kraken Futures fill that was reported but not booked when the executor restarts.

Every test uses a real SQLite database and the real startup of the executor. Only
Kraken's SDK, the message bus and the clock are replaced.
"""

import asyncio
import time
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
import pytest_asyncio
from sqlalchemy import select

from snapper.application.trade.futures_inventory_read import CurrentFuturesInventoryRead
from snapper.application.trade.futures_open_inventory import FuturesOpenOrdersSnapshot
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import TradeSideEnum
from snapper.data.models import VenueEvent
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import scoped_events
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import ORDER_FILL_REPORTED
from snapper.data.repository_types import VenueEventInsertRow
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)
from snapper.messaging.executors import base as executor_base
from snapper.messaging.executors.base import PendingOrderState
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import OrderRequestData
from tests.messaging.executors.test_executor_base import _CANCEL_CID
from tests.messaging.executors.test_executor_base import _REQUESTED_CANCEL_WALLET
from tests.messaging.executors.test_executor_base import _cancel_request
from tests.messaging.executors.test_executor_base import _seed_open_order_and_commands
from tests.messaging.executors.test_executor_fill_recovery_witnesses import _FuturesWitnessExecutor

type _Fills = dict[str, list[dict[str, object]]]


def _fills(*sizes: float) -> _Fills:
    """Return Kraken's list of fills for the order, ten minutes old."""
    at = (datetime.now(UTC) - timedelta(minutes=10)).isoformat()
    return {
        "fills": [
            {
                "fill_id": f"fill-{number}",
                "order_id": "ex-cancel",
                "cliOrdId": _CANCEL_CID,
                "symbol": "PF_XBTUSD",
                "side": "buy",
                "size": size,
                "price": 100.0,
                "fee_paid": 0.05,
                "fee_currency": "USD",
                "fillTime": at,
                "fillType": "taker",
            }
            for number, size in enumerate(sizes)
        ]
    }


def _status(status: str, filled: float) -> dict[str, list[dict[str, object]]]:
    """Return Kraken's status reply for the order. Only an open one says how large it is."""
    order: dict[str, object] = {
        "orderId": "ex-cancel",
        "cliOrdId": _CANCEL_CID,
        "symbol": "PF_XBTUSD",
        "side": "buy",
        "type": "limit",
        "filled": filled,
        "limitPrice": 100.0,
    }
    if status == "ENTERED_BOOK":
        order["quantity"] = 1.0
    return {"orders": [{"order": order, "status": status}]}


class _Venue:
    """One cancelled order for 1.0, its database, and the executor that runs now."""

    def __init__(self, repository: SQLAlchemyRepository) -> None:
        """Let Kraken say only that the order was cancelled."""
        self.repository = repository
        self.library = MagicMock()
        self.library.get_orders_status.return_value = {"orders": []}
        self.library.get_fills.return_value = _fills()
        self.library.cancel_order.return_value = {
            "cancelStatus": {
                "status": "cancelled",
                "orderEvents": [
                    {"type": "CANCEL", "order": {"orderId": "ex-cancel", "symbol": "PF_XBTUSD"}}
                ],
            }
        }
        self.published: list[ExecutionData] = []
        self.now = 1000.0
        self.executor: _FuturesWitnessExecutor

    def start(self) -> None:
        """Replace the executor with a new one that tracks nothing yet."""
        executor = _FuturesWitnessExecutor()
        executor.running = True
        executor.wallet_public_id = _REQUESTED_CANCEL_WALLET
        executor.repository = self.repository
        client = KrakenFuturesExchangeClient(
            api_key="k", api_secret="s", repository=self.repository
        )
        client.set_tracker(executor._tracker)
        client._trade_client = self.library
        executor.exchange_client = client
        executor._enforce_live_halt_at_venue = AsyncMock()

        async def publish(_: str, message: object) -> None:
            """Keep the published fills."""
            if isinstance(message, ExecutionData) and message.last_size:
                self.published.append(message)

        executor.msg_publisher = AsyncMock(send=AsyncMock(side_effect=publish))
        self.executor = executor

    async def restart(self) -> None:
        """Start a new executor that knows only what the database holds."""
        self.start()
        await self.executor._recover_pending_orders(ExchangeEnum.KRAKEN_FUTURES)

    def track(self, db_order_id: int, order_public_id: str) -> None:
        """Track the open order as after its submit."""
        request = OrderRequestData(
            public_id=order_public_id,
            timestamp=datetime.now(UTC),
            session_id="s1",
            sequence_id=1,
            exchange=ExchangeEnum.KRAKEN_FUTURES,
            mode=ExecutionModeEnum.LIVE,
            instrument="BTC-USD",
            side=TradeSideEnum.BUY,
            strategy_id="s1",
            order_type="limit",
            quantity=1.0,
            price=100.0,
            client_order_id=_CANCEL_CID,
            wallet_public_id=_REQUESTED_CANCEL_WALLET,
        )
        self.executor.pending_orders[_CANCEL_CID] = PendingOrderState(
            request=request,
            db_order_id=db_order_id,
            order_public_id=order_public_id,
            exchange_order_id="ex-cancel",
        )
        self.executor.client_by_exchange["ex-cancel"] = _CANCEL_CID

    async def reconcile(self, after_s: float = 61.0) -> None:
        """Run the review of cancelled orders some seconds later."""
        self.now += after_s
        await self.executor._retry_native_confirmed_terminals(ExchangeEnum.KRAKEN_FUTURES)

    def offline(self, *, status: bool = True, fills: bool = True) -> None:
        """Let the chosen parts of Kraken's API fail."""
        self.library.get_orders_status.side_effect = OSError("offline") if status else None
        self.library.get_fills.side_effect = OSError("offline") if fills else None

    @property
    def order(self) -> PendingOrderState | None:
        """The tracked order, if the executor still keeps it."""
        return self.executor.pending_orders.get(_CANCEL_CID)

    @property
    def booked(self) -> list[tuple[str | None, float]]:
        """Ids and sizes of all published fills, over all restarts."""
        return [(fill.trade_id, fill.last_size) for fill in self.published]

    async def stored(self) -> list[float | None]:
        """Reported quantities in the database, in their order."""
        async with self.repository.session() as session:
            rows = await session.scalars(
                select(VenueEvent.cum_fill_size)
                .where(VenueEvent.event_type == ORDER_FILL_REPORTED)
                .order_by(VenueEvent.id)
            )
            return list(rows)

    async def ends(self) -> list[tuple[str | None, float | None]]:
        """Status and quantity of the recorded ends of the order."""
        events = await self.repository.get_order_lifecycle_events([_CANCEL_CID])
        return [
            (event["status"], event["cum_fill_size"])
            for event in events
            if event["event_type"].startswith("order_terminal")
        ]

    async def report_unbooked(self) -> None:
        """Cancel, book 0.25, and see 0.75 once while the new fill can't be fetched."""
        await self.executor._process_cancel(_cancel_request(exchange="kraken_futures"))
        self.library.get_fills.return_value = _fills(0.25)
        await self.reconcile()
        self.library.get_fills.side_effect = [_fills(0.25, 0.5), OSError("offline")]
        await self.reconcile()
        self.offline(status=False, fills=False)
        self.library.get_fills.return_value = _fills(0.25)
        assert self.booked == [("fill-0", 0.25)]


@pytest_asyncio.fixture
async def venue(tmp_path: Path) -> AsyncIterator[_Venue]:
    """Start an executor for the order, with a clock that only the test moves."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'reported.db'}")
    await repository.create_all()
    made = _Venue(repository)
    with (
        patch.object(executor_base, "time", wraps=time) as clock,
        patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures"
            ".kraken_futures_ws_to_native",
            return_value="BTC-USD",
        ),
    ):
        clock.monotonic.side_effect = lambda: made.now
        db_order_id, order_public_id, _ = await _seed_open_order_and_commands(
            repository,
            _REQUESTED_CANCEL_WALLET,
            datetime.now(UTC) - timedelta(minutes=30),
            "kraken_futures",
        )
        made.start()
        made.track(db_order_id, order_public_id)
        yield made
    await repository.engine.dispose()


@pytest.mark.asyncio
async def test_two_stale_answers_after_a_restart_keep_the_order(venue: _Venue) -> None:
    """Hold the order as long as the reported fill is missing.

    Given: 0.25 is booked, 0.75 was reported, and the executor restarts.
    When: Every answer shows only the old 0.25, also after the review has ended.
    Then: The order stays tracked, and no final quantity is claimed.
    """
    await venue.report_unbooked()
    assert await venue.stored() == [0.75]
    await venue.restart()
    for _ in range(10):
        await venue.reconcile()
        assert venue.order is not None
    held = venue.executor.pending_orders[_CANCEL_CID]
    assert (held.cancel_reported_filled, held.cancel_proven_filled) == (0.75, None)
    assert await venue.stored() == [0.75]


@pytest.mark.asyncio
async def test_stale_answer_and_failed_reads_keep_the_order(venue: _Venue) -> None:
    """Hold the order when Kraken can't be read after one old answer.

    Given: 0.25 is booked, 0.75 was reported, and the executor restarts.
    When: One answer shows 0.25, and all later reads fail.
    Then: The order stays tracked.
    """
    await venue.report_unbooked()
    await venue.restart()
    await venue.reconcile()
    venue.offline()
    for _ in range(10):
        await venue.reconcile()
    assert venue.order is not None


@pytest.mark.asyncio
async def test_missing_fill_is_booked_once_over_two_restarts(venue: _Venue) -> None:
    """Book the missing fill under its own id, and never again.

    Given: 0.25 is booked, 0.75 was reported, and the executor restarts twice.
    When: Kraken shows the complete list, and the executor restarts once more.
    Then: The 0.5 is booked once, and the order closes with 0.75.
    """
    await venue.report_unbooked()
    await venue.restart()
    await venue.reconcile()
    await venue.restart()
    venue.library.get_fills.return_value = _fills(0.25, 0.5)
    await venue.reconcile()
    assert venue.booked == [("fill-0", 0.25), ("fill-1", 0.5)]
    await venue.restart()
    for _ in range(10):
        await venue.reconcile()
    assert venue.order is None
    assert venue.booked == [("fill-0", 0.25), ("fill-1", 0.5)]


@pytest.mark.asyncio
async def test_closed_order_is_not_reopened_by_its_old_report(venue: _Venue) -> None:
    """Leave a finished order alone after a restart.

    Given: An order that closed after its reported fill was booked.
    When: The executor restarts.
    Then: The order isn't tracked again.
    """
    await venue.report_unbooked()
    venue.library.get_fills.return_value = _fills(0.25, 0.5)
    for _ in range(10):
        await venue.reconcile()
    assert venue.order is None
    await venue.restart()
    assert venue.order is None


@pytest.mark.asyncio
async def test_order_without_a_stored_report_closes_as_before(venue: _Venue) -> None:
    """Keep the old behaviour for orders from before this record existed.

    Given: 0.25 is booked, nothing else was reported, and the executor restarts.
    When: Two reads agree on 0.25.
    Then: The order closes, and nothing was stored.
    """
    await venue.executor._process_cancel(_cancel_request(exchange="kraken_futures"))
    venue.library.get_fills.return_value = _fills(0.25)
    await venue.reconcile()
    await venue.restart()
    for _ in range(10):
        await venue.reconcile()
    assert venue.order is None
    assert (venue.booked, await venue.stored()) == ([("fill-0", 0.25)], [])


@pytest.mark.asyncio
async def test_failed_write_of_a_report_is_repeated(venue: _Venue) -> None:
    """Store the report in the next cycle when the database refuses it.

    Given: A report whose row can't be written.
    When: The next cycle runs.
    Then: The row is stored once.
    """
    write = venue.repository.insert_venue_event

    async def refuse_reports(row: VenueEventInsertRow) -> int:
        """Fail only for the reported fill."""
        if row["event_type"] == ORDER_FILL_REPORTED:
            raise OSError("database is locked")
        return await write(row)

    with patch.object(venue.repository, "insert_venue_event", side_effect=refuse_reports):
        await venue.report_unbooked()
    assert await venue.stored() == []
    await venue.reconcile()
    await venue.reconcile()
    assert await venue.stored() == [0.75]


@pytest.mark.asyncio
async def test_guards_and_commands_do_not_see_a_report(venue: _Venue) -> None:
    """Keep a provisional quantity away from everything that decides about orders.

    Given: A stored report.
    When: The lifecycle and the evidence of the order guard are read.
    Then: Neither contains it.
    """
    await venue.report_unbooked()
    lifecycle = await venue.repository.get_order_lifecycle_events([_CANCEL_CID])
    key = GuardKey(_REQUESTED_CANCEL_WALLET, "kraken_futures", _CANCEL_CID)
    async with venue.repository.session() as session:
        evidence = await scoped_events(session, key)
    seen = {event["event_type"] for event in lifecycle} | {event.event_type for event in evidence}
    assert "order_terminal" in seen
    assert ORDER_FILL_REPORTED not in seen


@pytest.mark.asyncio
async def test_direct_cancel_with_an_unbooked_fill_survives_a_restart(venue: _Venue) -> None:
    """Restore the order also when the answer to the cancel itself brings the report.

    Given: A cancel that Kraken answers with "not found", and fills of 0.75 in the read-back.
    When: The executor restarts before it booked anything, and Kraken shows an old list first.
    Then: The order is held for the 0.75, which is booked later, once. Then it closes, and
        claims no final quantity, because the time for a second look is over.
    """
    venue.library.cancel_order.return_value = {"cancelStatus": {"status": "notFound"}}
    venue.library.get_fills.return_value = _fills(0.25, 0.5)
    await venue.executor._process_cancel(_cancel_request(exchange="kraken_futures"))
    assert (venue.booked, await venue.stored()) == ([], [0.75])
    venue.library.get_fills.return_value = _fills(0.25)
    await venue.restart()
    for _ in range(10):
        await venue.reconcile()
    assert venue.order is not None
    assert venue.booked == []
    assert await venue.ends() == []
    venue.library.get_fills.return_value = _fills(0.25, 0.5)
    for _ in range(3):
        await venue.reconcile()
    assert venue.order is None
    assert venue.booked == [("fill-0", 0.25), ("fill-1", 0.5)]
    assert await venue.ends() == [("canceled", None)]


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["ENTERED_BOOK", "CANCELLED"])
async def test_unsettled_status_at_the_restore_keeps_the_report(venue: _Venue, status: str) -> None:
    """Don't take a status that settles nothing as the final quantity.

    Given: 0.25 is booked and 0.75 was reported before the restart.
    When: At the restore, Kraken shows 0.25 for an order that is open, or cancelled
        without saying what is left of it.
    Then: The order is held for the 0.75, and later closes with it.
    """
    await venue.report_unbooked()
    venue.library.get_orders_status.return_value = _status(status, 0.25)
    await venue.restart()
    held = venue.executor.pending_orders[_CANCEL_CID]
    assert (held.cancel_reported_filled, held.cancel_proven_filled) == (0.75, None)
    venue.library.get_orders_status.return_value = {"orders": []}
    venue.library.get_fills.return_value = _fills(0.25, 0.5)
    for _ in range(3):
        await venue.reconcile()
    assert venue.order is None
    assert venue.booked == [("fill-0", 0.25), ("fill-1", 0.5)]


@pytest.mark.asyncio
async def test_report_seen_only_at_the_restore_survives_the_next_restart(venue: _Venue) -> None:
    """Store a report at once when the restore itself is the only read that shows it.

    Given: A cancelled order with 0.25 booked and nothing else reported.
    When: Only the read of the restore shows 0.75, and the executor restarts again.
    Then: The 0.75 is stored, and the order stays tracked for it.
    """
    await venue.executor._process_cancel(_cancel_request(exchange="kraken_futures"))
    venue.library.get_fills.return_value = _fills(0.25)
    await venue.reconcile()
    venue.library.get_orders_status.return_value = _status("ENTERED_BOOK", 0.75)
    await venue.restart()
    assert await venue.stored() == [0.75]
    venue.library.get_orders_status.return_value = {"orders": []}
    await venue.restart()
    for _ in range(10):
        await venue.reconcile()
    assert venue.order is not None


@pytest.mark.asyncio
async def test_slow_inventory_does_not_keep_the_review_waiting(venue: _Venue) -> None:
    """Review confirmed ends before the inventory, which can take up the whole cycle.

    Given: A cancelled order whose review is due, and an inventory read that hangs.
    When: The cycle runs out of time.
    Then: The visible fill is booked all the same.
    """
    await venue.executor._process_cancel(_cancel_request(exchange="kraken_futures"))
    venue.library.get_fills.return_value = _fills(0.25)
    venue.now += 61
    entered = asyncio.Event()

    async def hang(*_: object) -> None:
        """Wait for an answer that never comes."""
        entered.set()
        await asyncio.Event().wait()

    with patch.object(venue.executor, "_current_native_inventory", side_effect=hang):
        cycle = asyncio.create_task(venue.executor._reconcile_with_exchange())
        await entered.wait()
        cycle.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cycle
    assert venue.booked == [("fill-0", 0.25)]


@pytest.mark.asyncio
async def test_open_inventory_of_one_cycle_holds_the_order_in_the_next(venue: _Venue) -> None:
    """Start the inference over in the cycle after the inventory listed the order.

    Given: A cancelled order, one read that inferred 0.25, and an inventory of the same
        cycle that lists the order as open.
    When: The next cycle infers 0.25 again.
    Then: The order isn't closed, because that read counts as the first one.
    """
    await venue.executor._process_cancel(_cancel_request(exchange="kraken_futures"))
    venue.library.get_fills.return_value = _fills(0.25)
    listed = MagicMock(spec=FuturesOpenOrdersSnapshot)
    listed.orders = (SimpleNamespace(venue_order_id="ex-cancel"),)
    read = CurrentFuturesInventoryRead(listed, None, "available")
    with patch.object(venue.executor, "_current_native_inventory", return_value=read):
        for _ in range(2):
            venue.now += 61
            assert await venue.executor._reconcile_with_exchange()
    assert venue.order is not None
    assert venue.order.cancel_proven_filled is None


@pytest.mark.asyncio
async def test_open_status_with_more_filled_counts_as_reported(venue: _Venue) -> None:
    """Keep the filled quantity of an open order as reported.

    Given: 0.25 is booked, and the status shows the order open with 0.75 filled.
    When: Later reads show only the old 0.25.
    Then: The order is held for the 0.75, which is stored for a restart.
    """
    await venue.executor._process_cancel(_cancel_request(exchange="kraken_futures"))
    venue.library.get_fills.return_value = _fills(0.25)
    await venue.reconcile()
    venue.library.get_orders_status.return_value = _status("ENTERED_BOOK", 0.75)
    await venue.reconcile()
    venue.library.get_orders_status.return_value = {"orders": []}
    for _ in range(10):
        await venue.reconcile()
    assert venue.order is not None
    assert await venue.stored() == [0.75]


@pytest.mark.asyncio
async def test_cancelled_status_without_quantity_goes_on_with_the_review(venue: _Venue) -> None:
    """Look at the list of fills when the status proves the end, but not the quantity.

    Given: A status that says "cancelled" without what is left, and a list with 0.25.
    When: The next read shows the late 0.5 as well.
    Then: Both are booked before the order closes.
    """
    await venue.executor._process_cancel(_cancel_request(exchange="kraken_futures"))
    venue.library.get_orders_status.return_value = _status("CANCELLED", 0.0)
    venue.library.get_fills.return_value = _fills(0.25)
    await venue.reconcile()
    assert venue.order is not None
    venue.library.get_orders_status.return_value = {"orders": []}
    venue.library.get_fills.return_value = _fills(0.25, 0.5)
    for _ in range(3):
        await venue.reconcile()
    assert venue.order is None
    assert venue.booked == [("fill-0", 0.25), ("fill-1", 0.5)]
