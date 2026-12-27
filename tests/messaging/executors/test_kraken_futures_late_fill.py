"""A futures order whose last fill Kraken shows late, seen through the executor (snapper#1008)."""

import time
from collections.abc import Iterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from itertools import chain
from itertools import repeat
from types import SimpleNamespace
from typing import Any
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest

from snapper.application.trade.futures_inventory_read import CurrentFuturesInventoryRead
from snapper.application.trade.futures_open_inventory import FuturesOpenOrdersSnapshot
from snapper.core.types import ExchangeEnum
from snapper.core.types import OrderEventEnum
from snapper.data.repository_types import OrderRow
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.messaging.executors import base as executor_base
from snapper.messaging.executors.base import PendingOrderState
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import OrderCancelData
from tests.messaging.executors.test_executor_fill_recovery_witnesses import _FuturesWitnessExecutor
from tests.messaging.executors.test_executor_fill_recovery_witnesses import (
    _setup_native_futures_reconcile_executor,
)

type _Fills = dict[str, list[dict[str, object]]]


def _fills(*sizes: float) -> _Fills:
    """Return Kraken's list of fills for the order, ten minutes old."""
    at = (datetime.now(UTC) - timedelta(minutes=10)).isoformat()
    return {
        "fills": [
            {
                "fill_id": f"fill-{number}",
                "order_id": "ex-1",
                "cliOrdId": "c1",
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


def _open_status() -> dict[str, list[dict[str, object]]]:
    """Return Kraken's status reply for the order while it is open, with 0.5 filled."""
    order = {
        "orderId": "ex-1",
        "cliOrdId": "c1",
        "symbol": "PF_XBTUSD",
        "side": "buy",
        "type": "limit",
        "quantity": 2.0,
        "filled": 0.5,
        "limitPrice": 100.0,
    }
    return {"orders": [{"order": order, "status": "ENTERED_BOOK"}]}


def _cancelled_status(quantity: float, filled: float | None) -> dict[str, list[dict[str, object]]]:
    """Return Kraken's status reply for the cancelled order, with the open and filled quantity."""
    reply = _open_status()
    reply["orders"][0]["status"] = "CANCELLED"
    cast(dict[str, object], reply["orders"][0]["order"]).update(quantity=quantity, filled=filled)
    return reply


class _Venue:
    """An order for 2.0 that Kraken no longer lists, and the executor that tracks it."""

    def __init__(self) -> None:
        """Track the order, and let Kraken say only that it was cancelled."""
        self.executor: _FuturesWitnessExecutor
        self.pending: PendingOrderState
        self.ledger: list[ExecutionData]
        self.executor, client, self.order, self.pending, self.ledger = (
            _setup_native_futures_reconcile_executor()
        )
        self.library = MagicMock()
        self.library.get_orders_status.return_value = {"orders": []}
        self.library.get_fills.return_value = _fills()
        self.library.cancel_order.return_value = {
            "cancelStatus": {
                "status": "cancelled",
                "orderEvents": [
                    {"type": "CANCEL", "order": {"orderId": "ex-1", "symbol": "PF_XBTUSD"}}
                ],
            }
        }
        client._trade_client = self.library
        self.record = AsyncMock(return_value="BTC-USD-PERP")
        self.executor._record_or_hold_order_terminal = self.record
        self.now = 1000.0

    async def cancel(self) -> None:
        """Send the cancel of the order."""
        await self.executor._process_cancel(
            OrderCancelData(
                public_id="cancel-1",
                timestamp=datetime.now(UTC),
                session_id="s1",
                sequence_id=2,
                exchange=ExchangeEnum.KRAKEN_FUTURES,
                instrument=self.order.instrument,
                client_order_id="c1",
                exchange_order_id="ex-1",
            )
        )

    async def stream(self, fill_id: str) -> None:
        """Receive a fill of 0.5 from the private stream."""
        await self.executor._process_execution(
            ExecutionUpdate(
                order_id="ex-1",
                exec_type="trade",
                symbol="BTC-USD-PERP",
                side=OrderSideEnum.BUY,
                order_type=ExchangeOrderTypeEnum.LIMIT,
                order_status=ExchangeOrderStatusEnum.OPEN,
                timestamp=datetime.now(UTC),
                last_qty=0.5,
                last_price=100.0,
                exec_id=fill_id,
                fee_usd_equiv=0.05,
            )
        )

    async def reconcile(self, after_s: float) -> None:
        """Run a reconciliation cycle some seconds later."""
        self.now += after_s
        await self.executor._reconcile_with_exchange()

    @property
    def booked(self) -> float:
        """Quantity of all published fills."""
        return sum(fill.last_size for fill in self.ledger)

    @property
    def tracked(self) -> bool:
        """Whether the executor still keeps the order."""
        return "c1" in self.executor.pending_orders

    @property
    def recorded(self) -> list[float | None]:
        """Final quantities of the recorded terminals, in their order."""
        return [call.args[1]["cum_fill_size"] for call in self.record.await_args_list]


@pytest.fixture
def venue() -> Iterator[_Venue]:
    """Give a tracked order and a clock that only the test moves."""
    made = _Venue()
    with (
        patch.object(executor_base, "time", wraps=time) as clock,
        patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures"
            ".kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ),
    ):
        clock.monotonic.side_effect = lambda: made.now
        yield made


async def test_fill_shown_after_the_first_read_is_booked(venue: _Venue) -> None:
    """Book the whole order although its last fill comes late.

    Given: A cancel without a quantity, and a list of fills that shows 1.5 of 2.0.
    When: The next read shows the remaining 0.5.
    Then: The first part is booked at once, the rest once, and the order closes with 2.0.
    """
    await venue.cancel()
    venue.library.get_fills.return_value = _fills(1.5)
    await venue.reconcile(61)
    assert (venue.booked, venue.tracked) == (1.5, True)
    venue.library.get_fills.return_value = _fills(1.5, 0.5)
    await venue.reconcile(30)
    assert venue.booked == 1.5
    await venue.reconcile(31)
    assert (venue.booked, venue.tracked) == (2.0, False)
    assert len(venue.ledger) == 2
    assert set(venue.recorded) == {None}


async def test_every_larger_part_starts_a_new_minute(venue: _Venue) -> None:
    """Wait again when the part has grown but doesn't fill the order.

    Given: A first read with 0.5, and a second one with 1.0.
    When: The third read, a minute later, shows 1.0 again.
    Then: The order stays tracked after the second read, and closes with 1.0 after the third.
    """
    await venue.cancel()
    venue.library.get_fills.return_value = _fills(0.5)
    await venue.reconcile(61)
    venue.library.get_fills.return_value = _fills(0.5, 0.5)
    await venue.reconcile(61)
    assert (venue.booked, venue.tracked) == (1.0, True)
    await venue.reconcile(61)
    assert (venue.booked, venue.tracked) == (1.0, False)
    assert venue.recorded[-1] == 1.0


async def test_part_that_stays_the_same_closes_after_the_second_read(venue: _Venue) -> None:
    """Close an order that really ended with a part.

    Given: A cancel without a quantity and a list of fills that keeps showing 1.5.
    When: Two reads, a minute apart, agree.
    Then: The part is booked at the first read, and the order closes at the second.
    """
    await venue.cancel()
    venue.library.get_fills.return_value = _fills(1.5)
    await venue.reconcile(61)
    assert (venue.booked, venue.tracked) == (1.5, True)
    await venue.reconcile(61)
    assert (venue.booked, venue.tracked) == (1.5, False)
    assert venue.recorded[-1] == 1.5


async def test_not_found_answer_to_the_cancel_is_no_final_quantity(venue: _Venue) -> None:
    """Treat an end that is read after the answer ``notFound`` as not proven.

    Given: A cancel that Kraken answers with ``notFound``, and fills for 1.5 of 2.0.
    When: The executor handles the cancel, and later reads the whole quantity.
    Then: ``CANCELLED`` waits until the 1.5 is booked, and the late 0.5 is booked as well.
    """
    venue.library.cancel_order.return_value = {"cancelStatus": {"status": "notFound"}}
    venue.library.get_fills.return_value = _fills(1.5)
    publish = AsyncMock()
    venue.executor._publish_cancel_event = publish
    await venue.cancel()
    publish.assert_not_awaited()
    await venue.reconcile(1)
    assert (venue.booked, venue.tracked) == (1.5, True)
    assert [call.args[1] for call in publish.await_args_list] == [OrderEventEnum.CANCELLED]
    venue.library.get_fills.return_value = _fills(1.5, 0.5)
    await venue.reconcile(61)
    assert (venue.booked, venue.tracked) == (2.0, False)


async def test_failed_read_does_not_close_the_order(venue: _Venue) -> None:
    """Read again after a failed review, but not for ever.

    Given: A cancel without a quantity.
    When: The first read of the review fails and the next one shows a part.
    Then: The order stays tracked and the part is booked.
    """
    await venue.cancel()
    venue.library.get_fills.side_effect = OSError("offline")
    await venue.reconcile(61)
    assert venue.tracked
    venue.library.get_fills.side_effect = None
    venue.library.get_fills.return_value = _fills(1.5)
    await venue.reconcile(60)
    assert (venue.booked, venue.tracked) == (1.5, True)


async def test_order_without_a_visible_fill_closes_after_six_minutes(venue: _Venue) -> None:
    """Close the order without a quantity when Kraken answers but shows no fill.

    Given: A cancel without a quantity, and reads that find nothing.
    When: Six minutes have passed since the cancel.
    Then: The order closes, and its record claims no final quantity.
    """
    await venue.cancel()
    await venue.reconcile(61)
    await venue.reconcile(298)
    assert venue.tracked
    await venue.reconcile(1)
    assert (venue.booked, venue.tracked) == (0, False)
    assert set(venue.recorded) == {None}


async def test_outage_alone_never_closes_the_order(venue: _Venue) -> None:
    """Wait for Kraken when it couldn't be read at all.

    Given: A cancel without a quantity, and an outage that lasts longer than the review.
    When: Kraken answers again and shows 1.5.
    Then: The order was still tracked, the 1.5 is booked, and a second read closes it.
    """
    await venue.cancel()
    venue.library.get_fills.side_effect = OSError("offline")
    await venue.reconcile(900)
    assert (venue.booked, venue.tracked) == (0, True)
    venue.library.get_fills.side_effect = None
    venue.library.get_fills.return_value = _fills(1.5)
    await venue.reconcile(60)
    assert (venue.booked, venue.tracked) == (1.5, True)
    await venue.reconcile(60)
    assert (venue.booked, venue.tracked, venue.recorded[-1]) == (1.5, False, 1.5)


async def test_late_part_does_not_move_the_end_of_the_review(venue: _Venue) -> None:
    """Keep the end of the review once Kraken could be read.

    Given: Reads that showed no fill until 350 seconds after the cancel.
    When: The first part appears then, and the next cycle comes at 370 seconds.
    Then: The part is booked at once, and the order closes without a claimed quantity.
    """
    await venue.cancel()
    await venue.reconcile(300)
    venue.library.get_fills.return_value = _fills(1.5)
    await venue.reconcile(50)
    assert (venue.booked, venue.tracked) == (1.5, True)
    await venue.reconcile(20)
    assert not venue.tracked
    assert set(venue.recorded) == {None}


@pytest.mark.parametrize("read_first", [True, False], ids=["read-failed", "no-read-yet"])
async def test_repeated_cancel_does_not_end_the_review(venue: _Venue, read_first: bool) -> None:
    """Keep the order when it is cancelled again before Kraken has answered.

    Given: A due review without an answer, because its read failed or hasn't run yet.
    When: A second cancel without a quantity succeeds.
    Then: The order keeps its route, and the fill that shows up later is booked.
    """
    await venue.cancel()
    venue.library.get_fills.side_effect = OSError("offline")
    if read_first:
        await venue.reconcile(61)
    venue.now += 62
    await venue.cancel()
    assert venue.tracked and venue.executor.client_by_exchange == {"ex-1": "c1"}
    venue.library.get_fills.side_effect = None
    venue.library.get_fills.return_value = _fills(1.5, 0.5)
    await venue.reconcile(60)
    assert (venue.booked, venue.tracked) == (2.0, False)


@pytest.mark.parametrize("missing", [1.5, 0.5], ids=["larger", "same-size"])
async def test_list_without_the_streamed_fill_proves_nothing(venue: _Venue, missing: float) -> None:
    """Don't take a list as final that lacks a fill which the stream has booked.

    Given: The stream booked 0.5, and two reads show only the other fill of the order.
    When: The list becomes complete.
    Then: Nothing was proven before, and every fill is booked once.
    """
    await venue.cancel()
    complete = _fills(missing, 0.5)
    await venue.stream("fill-1")
    assert venue.booked == 0.5
    venue.library.get_fills.return_value = _fills(missing)
    await venue.reconcile(61)
    await venue.reconcile(61)
    assert (venue.booked, venue.tracked, venue.pending.cancel_proven_filled) == (0.5, True, None)
    venue.library.get_fills.return_value = complete
    await venue.reconcile(61)
    assert venue.booked == missing + 0.5
    assert len(venue.ledger) == 2


async def test_changing_list_is_no_repeated_read(venue: _Venue) -> None:
    """Compare what Kraken shows, not what is booked.

    Given: A part of 1.5 that is booked after the first read.
    When: The next read shows only 1.0 of it.
    Then: The order stays tracked without a proven quantity.
    """
    await venue.cancel()
    venue.library.get_fills.return_value = _fills(1.0, 0.5)
    await venue.reconcile(61)
    venue.library.get_fills.return_value = _fills(1.0)
    await venue.reconcile(61)
    assert (venue.booked, venue.tracked, venue.pending.cancel_proven_filled) == (1.5, True, None)


async def test_adopted_order_waits_for_the_second_read(venue: _Venue) -> None:
    """Don't take the first part as final after a lost answer either.

    Given: An order that ended while its answer was lost, with 1.5 of 2.0 shown.
    When: The executor adopts it, and the rest shows up a minute later.
    Then: The end is recorded without a quantity at first, and the late 0.5 is booked.
    """
    venue.library.get_fills.return_value = _fills(1.5)
    futures = ExchangeEnum.KRAKEN_FUTURES
    assert not await venue.executor._reconcile_disappeared_order(futures, "ex-1", venue.pending)
    assert (venue.booked, venue.tracked, venue.recorded) == (1.5, True, [None])
    await venue.reconcile(30)
    assert venue.tracked
    venue.library.get_fills.return_value = _fills(1.5, 0.5)
    await venue.reconcile(31)
    assert (venue.booked, venue.tracked) == (2.0, False)
    assert not venue.executor.orphaned_executions


async def test_adoption_books_the_part_although_the_next_read_fails(venue: _Venue) -> None:
    """Keep the fill that the adoption has seen when Kraken's status then fails.

    Given: An order that ended while its answer was lost, with 1.5 of 2.0 shown once.
    When: Every later read of its status fails.
    Then: The 1.5 is booked anyway, and the order closes at the end of the review.
    """
    venue.library.get_fills.return_value = _fills(1.5)
    venue.library.get_orders_status.side_effect = [{"orders": []}, *[OSError("offline")] * 9]
    futures = ExchangeEnum.KRAKEN_FUTURES
    assert not await venue.executor._reconcile_disappeared_order(futures, "ex-1", venue.pending)
    assert (venue.booked, venue.tracked) == (1.5, True)
    await venue.reconcile(361)
    assert (venue.booked, venue.tracked) == (1.5, False)
    assert set(venue.recorded) == {None}


async def test_lower_reads_do_not_clear_a_higher_report(venue: _Venue) -> None:
    """Hold the order while a fill that Kraken once showed is not booked.

    Given: A booked 0.5, and a read with 1.5 whose larger fill couldn't be fetched.
    When: Later reads show only the 0.5, also after the end of the review.
    Then: The order stays tracked, and closes when the missing fill can be booked.
    """
    await venue.cancel()
    venue.library.get_fills.return_value = _fills(0.5)
    await venue.reconcile(61)
    venue.library.get_fills.side_effect = [_fills(0.5, 1.0), OSError("offline")]
    await venue.reconcile(61)
    venue.library.get_fills.side_effect = None
    for _ in range(5):
        await venue.reconcile(61)
    assert (venue.booked, venue.tracked, venue.pending.cancel_proven_filled) == (0.5, True, None)
    venue.library.get_fills.return_value = _fills(0.5, 1.0)
    await venue.reconcile(61)
    assert venue.booked == 1.5
    await venue.reconcile(61)
    assert not venue.tracked


async def test_order_closed_during_the_read_is_left_alone(venue: _Venue) -> None:
    """Don't raise the reported quantity of an order that isn't tracked any more.

    Given: An order that was closed while a read of its fills was on its way.
    When: The read shows 1.5.
    Then: Nothing is noted, so a later report of 1.5 can still reopen the order.
    """
    venue.library.get_fills.return_value = _fills(1.5)
    snapshot = await venue.executor._get_order_for_expected_amount("ex-1", "BTC-USD-PERP", 2.0)
    venue.executor.pending_orders.clear()
    await venue.executor._note_inferred_end(venue.pending, snapshot, ExchangeEnum.KRAKEN_FUTURES)
    await venue.executor._note_listed_fills(venue.pending, "ex-1", ExchangeEnum.KRAKEN_FUTURES)
    assert venue.pending.cancel_reported_filled == 0.0
    assert venue.executor._resume_terminal_increase(venue.pending, "ex-1", 1.5)


async def test_order_filled_during_the_adoption_gets_no_cancel(venue: _Venue) -> None:
    """Don't record a cancel for an order that the stream has just filled.

    Given: An adoption whose status read shows 1.5 of 2.0.
    When: The stream books the whole order before that answer is handled.
    Then: The order is closed as filled, and no cancel is recorded for it.
    """
    venue.library.get_fills.return_value = _fills(1.5)
    note = venue.executor._note_inferred_end

    async def fill_first(*args: Any) -> None:
        """Close the order, as the stream does, and go on with the read."""
        venue.executor.pending_orders.clear()
        await note(*args)

    with patch.object(venue.executor, "_note_inferred_end", side_effect=fill_first):
        await venue.executor._reconcile_disappeared_order(
            ExchangeEnum.KRAKEN_FUTURES, "ex-1", venue.pending
        )
    assert (venue.recorded, venue.booked) == ([], 0)
    assert venue.pending.stream_terminal_pending is None


async def test_empty_list_without_a_status_is_no_answer(venue: _Venue) -> None:
    """Keep the order while Kraken says nothing about it.

    Given: A cancel without a quantity, a status that can't be read, and an empty list of fills.
    When: That lasts longer than the review, and the list then shows 1.5.
    Then: The order was still tracked, the 1.5 is booked, and a second read closes it.
    """
    await venue.cancel()
    venue.library.get_orders_status.side_effect = OSError("offline")
    for _ in range(8):
        await venue.reconcile(61)
    assert (venue.booked, venue.tracked) == (0, True)
    venue.library.get_orders_status.side_effect = None
    venue.library.get_fills.return_value = _fills(1.5)
    for _ in range(2):
        await venue.reconcile(61)
    assert (venue.booked, venue.tracked, venue.recorded[-1]) == (1.5, False, 1.5)


async def test_reported_part_is_booked_while_the_status_is_unavailable(venue: _Venue) -> None:
    """Use the healthy list of fills when only the order status fails.

    Given: A cancel that is read back once with 1.5, before the status starts to fail.
    When: The reconciliation runs.
    Then: The 1.5 is booked from the list, and ``CANCELLED`` no longer waits.
    """
    venue.library.cancel_order.return_value = {"cancelStatus": {"status": "notFound"}}
    venue.library.get_fills.return_value = _fills(1.5)
    await venue.cancel()
    venue.library.get_orders_status.side_effect = OSError("offline")
    await venue.reconcile(1)
    assert (venue.booked, venue.tracked, venue.pending.cancel_event_held) == (1.5, True, False)


async def test_fresh_part_is_booked_before_its_end_is_visible(venue: _Venue) -> None:
    """Book a part whose fills are too new to say how the order ended.

    Given: A cancel without a quantity, and a fill of 1.5 that is only seconds old.
    When: The review reads the order, which Kraken no longer lists.
    Then: The 1.5 is booked, although nothing says yet that it is final.
    """
    await venue.cancel()
    fills = _fills(1.5)
    fills["fills"][0]["fillTime"] = datetime.now(UTC).isoformat()
    venue.library.get_fills.return_value = fills
    await venue.reconcile(61)
    assert (venue.booked, venue.tracked, venue.pending.cancel_proven_filled) == (1.5, True, None)


async def test_higher_report_stays_the_target_after_a_lower_read(venue: _Venue) -> None:
    """Fetch the missing fill also after a lower read and a failing status.

    Given: A booked 0.5, an unbooked report of 1.5, and then a read with only 0.5.
    When: The status fails while the list shows all fills again.
    Then: The missing fill is booked.
    """
    await venue.cancel()
    venue.library.get_fills.return_value = _fills(0.5)
    await venue.reconcile(61)
    venue.library.get_fills.side_effect = [_fills(0.5, 1.0), OSError("offline")]
    await venue.reconcile(61)
    venue.library.get_fills.side_effect = None
    await venue.reconcile(61)
    assert venue.booked == 0.5
    venue.library.get_orders_status.side_effect = OSError("offline")
    venue.library.get_fills.return_value = _fills(0.5, 1.0)
    await venue.reconcile(61)
    assert venue.booked == 1.5


async def test_restart_finds_an_unbooked_report_again(venue: _Venue) -> None:
    """Read the fills again after a restart that forgot an unbooked report.

    Given: A restored review whose report of 1.5 was lost, with 0.5 booked.
    When: Kraken can't be read for longer than the review, then answers once with the old
        0.5, and then with everything.
    Then: Neither the outage nor the old answer closes the order, and the 1.0 is booked.
    """
    complete = _fills(0.5, 1.0)
    await venue.cancel()
    venue.library.get_fills.return_value = _fills(0.5)
    await venue.reconcile(61)
    venue.pending.terminal_review_at = venue.pending.review_deadline = None
    venue.pending.inferred_fill = None
    venue.pending.cancel_reported_filled = venue.pending.cancel_unproven_filled = 0.0
    venue.pending.start_native_review(elapsed_s=500)
    venue.library.get_orders_status.side_effect = OSError("offline")
    venue.library.get_fills.side_effect = OSError("offline")
    await venue.reconcile(400)
    assert venue.tracked
    venue.library.get_orders_status.side_effect = venue.library.get_fills.side_effect = None
    await venue.reconcile(61)
    assert (venue.booked, venue.tracked) == (0.5, True)
    venue.library.get_fills.return_value = complete
    await venue.reconcile(50)
    await venue.reconcile(11)
    assert venue.booked == 1.5


async def test_fill_sizes_are_added_exactly(venue: _Venue) -> None:
    """Recognise the whole list although its sizes have no exact binary form.

    Given: Fills whose sizes Kraken writes as the texts "0.1" and "0.2".
    When: Two reads agree.
    Then: Both are booked, and the order closes with 0.3.
    """
    await venue.cancel()
    fills = _fills(0.1, 0.2)
    for fill in fills["fills"]:
        fill["size"] = str(fill["size"])
    venue.library.get_fills.return_value = fills
    await venue.reconcile(61)
    assert len(venue.ledger) == 2
    await venue.reconcile(61)
    assert not venue.tracked
    assert venue.recorded[-1] == 0.3


@pytest.mark.parametrize("opens_after_s", [61, 360])
@pytest.mark.parametrize("shown_by", ["status", "inventory"])
async def test_order_that_opens_again_starts_the_inference_over(
    venue: _Venue, shown_by: str, opens_after_s: int
) -> None:
    """Don't confirm a fill with a read from before the order was open again.

    Given: An inferred 0.5, after which Kraken shows the order as open again, before or
        after the end of the review.
    When: The order is gone once more, and one read shows 0.5.
    Then: That read proves nothing. The late 1.0 is booked once, and the order closes.
    """
    await venue.cancel()
    venue.library.get_fills.return_value = _fills(0.5)
    await venue.reconcile(61)
    if shown_by == "status":
        venue.library.get_orders_status.return_value = _open_status()
        await venue.reconcile(opens_after_s)
        venue.library.get_orders_status.return_value = {"orders": []}
        await venue.reconcile(61)
    else:
        listed = MagicMock(spec=FuturesOpenOrdersSnapshot)
        listed.orders = (
            SimpleNamespace(venue_order_id="ex-1"),
            SimpleNamespace(venue_order_id="other"),
        )
        venue.executor.repository = None
        read = CurrentFuturesInventoryRead(listed, None, "available")
        with patch.object(venue.executor, "_current_native_inventory", return_value=read):
            await _FuturesWitnessExecutor._recover_native_inventory_orders(
                venue.executor,
                venue.executor._require_exchange_client(),
                ExchangeEnum.KRAKEN_FUTURES,
            )
        await venue.reconcile(opens_after_s)
    assert (venue.booked, venue.tracked, venue.pending.cancel_proven_filled) == (0.5, True, None)
    venue.library.get_fills.return_value = _fills(0.5, 1.0)
    for _ in range(3):
        await venue.reconcile(61)
    assert (venue.booked, venue.tracked) == (1.5, False)


async def test_restored_review_reads_twice_as_well(venue: _Venue) -> None:
    """Go on with the review after a restart between the two reads.

    Given: An adopted order whose end was recorded without a quantity, as a restart restores it.
    When: Two reads after the restart show the same part, and the first is still unconfirmed.
    Then: The first read leaves the order tracked, and the second closes it with the part.
    """
    venue.library.get_fills.return_value = _fills(1.5)
    await venue.executor._reconcile_disappeared_order(
        ExchangeEnum.KRAKEN_FUTURES, "ex-1", venue.pending
    )
    venue.pending.inferred_fill = None
    await venue.reconcile(61)
    assert venue.tracked
    await venue.reconcile(61)
    assert (venue.booked, venue.tracked) == (1.5, False)
    assert venue.recorded[-1] == 1.5


async def test_journaled_order_is_left_to_its_journal(venue: _Venue) -> None:
    """Close an order at once whose journal reads the venue itself.

    Given: An order that belongs to the one-shot journal.
    When: Its end is inferred from a part.
    Then: The part is booked and the order closes without a claimed final quantity.
    """
    venue.pending.oneshot = True
    venue.library.get_fills.return_value = _fills(1.5)
    futures = ExchangeEnum.KRAKEN_FUTURES
    assert await venue.executor._reconcile_disappeared_order(futures, "ex-1", venue.pending)
    assert (venue.booked, venue.tracked, venue.recorded) == (1.5, False, [None])


@pytest.mark.parametrize("status", ["ENTERED_BOOK", "CANCELLED"])
async def test_late_status_of_a_closed_order_changes_nothing(venue: _Venue, status: str) -> None:
    """Leave an order alone that was closed while its status was read.

    Given: A cancelled order with 0.5 booked, whose status is being read.
    When: The order is closed, and only then the status arrives with 1.5 filled.
    Then: The status isn't noted, so the next report of 1.5 reopens the order.
    """
    await venue.cancel()
    venue.library.get_fills.return_value = _fills(0.5)
    await venue.reconcile(61)
    executor = venue.executor

    def close_first(*_: object, **__: object) -> dict[str, list[dict[str, object]]]:
        """Close the order before the answer is there."""
        executor._retired_pending["c1"] = executor.pending_orders.pop("c1")
        reply = _open_status()
        reply["orders"][0]["status"] = status
        cast(dict[str, object], reply["orders"][0]["order"])["filled"] = 1.5
        return reply

    venue.library.get_orders_status.side_effect = close_first
    await venue.reconcile(61)
    assert (venue.pending.cancel_reported_filled, venue.pending.cancel_proven_filled) == (0.5, None)
    assert executor._resume_terminal_increase(venue.pending, "ex-1", 1.5)


@pytest.mark.parametrize("seen_at_once", [True, False], ids=["listed", "late"])
async def test_cancel_without_a_filled_quantity_waits_for_the_fills(
    venue: _Venue, seen_at_once: bool
) -> None:
    """Book the fill of an order that Kraken calls cancelled without a quantity (snapper#1187).

    Given: A tracked order for 2.0 that is gone, a status ``CANCELLED`` with ``filled: null``,
        and a fill of 0.5 that Kraken lists at once or a minute later.
    When: Reconciliation reads the status, and Kraken then forgets the order.
    Then: The order stays tracked, the 0.5 is booked once, and only then the order closes with it.
    """
    futures = ExchangeEnum.KRAKEN_FUTURES
    venue.library.get_orders_status.return_value = _cancelled_status(2.0, None)
    venue.library.get_fills.return_value = _fills(0.5) if seen_at_once else _fills()
    assert not await venue.executor._reconcile_disappeared_order(futures, "ex-1", venue.pending)
    assert (venue.booked, venue.tracked) == (0.5 if seen_at_once else 0, True)
    assert venue.recorded == [None]
    venue.library.get_orders_status.return_value = {"orders": []}
    venue.library.get_fills.return_value = _fills(0.5)
    await venue.reconcile(61)
    assert (venue.booked, venue.tracked) == (0.5, True)
    await venue.reconcile(61)
    assert (venue.booked, venue.tracked, len(venue.ledger)) == (0.5, False, 1)
    assert venue.recorded[-1] == 0.5


async def test_cancel_that_never_gets_a_quantity_closes_without_one(venue: _Venue) -> None:
    """End the review although Kraken keeps answering without a quantity.

    Given: A status that stays ``CANCELLED`` with ``filled: null``, and no fill.
    When: Reconciliation goes on until six minutes have passed.
    Then: The order stays tracked until then, and closes without a claimed quantity.
    """
    venue.library.get_orders_status.return_value = _cancelled_status(2.0, None)
    futures = ExchangeEnum.KRAKEN_FUTURES
    assert not await venue.executor._reconcile_disappeared_order(futures, "ex-1", venue.pending)
    for _ in range(5):
        await venue.reconcile(61)
        assert venue.tracked
    await venue.reconcile(61)
    assert (venue.booked, venue.tracked) == (0, False)
    assert set(venue.recorded) == {None}


def _unusable_fills() -> _Fills:
    """Return a list of fills whose entry for the order lacks its ID."""
    fills = _fills(2.0)
    fills["fills"][0]["fill_id"] = None
    return fills


def _incomplete_fills(*sizes: float) -> _Fills:
    """Return a list of fills whose last entry doesn't say which order it belongs to."""
    fills = _fills(*sizes)
    fills["fills"][-1]["order_id"] = None
    return fills


@pytest.mark.parametrize("answers_first", [0, 2], ids=["never-read", "read-before"])
@pytest.mark.parametrize(
    "outage",
    [ConnectionRefusedError("offline"), _unusable_fills(), _incomplete_fills(2.0)],
    ids=["failed", "unusable", "incomplete"],
)
async def test_outage_of_the_fills_alone_never_closes_the_order(
    venue: _Venue, outage: OSError | _Fills, answers_first: int
) -> None:
    """Don't take a list of fills that can't be read for an empty one.

    Given: A status that stays ``CANCELLED`` with ``filled: null``, and a list of fills that
        can't be read or used, from the start or after two empty answers.
    When: That lasts longer than the review, and the list then shows the whole order.
    Then: The order was still tracked, and the fill is booked once.
    """
    futures = ExchangeEnum.KRAKEN_FUTURES
    venue.library.get_orders_status.return_value = _cancelled_status(2.0, None)
    broken: dict[str, object] = (
        {"side_effect": outage} if isinstance(outage, OSError) else {"return_value": outage}
    )
    if not answers_first:
        venue.library.get_fills.configure_mock(**broken)
    assert not await venue.executor._reconcile_disappeared_order(futures, "ex-1", venue.pending)
    for _ in range(answers_first):
        await venue.reconcile(61)
    venue.library.get_fills.configure_mock(**broken)
    for _ in range(7):
        await venue.reconcile(61)
    assert (venue.booked, venue.tracked) == (0, True)
    venue.library.get_fills.configure_mock(side_effect=None, return_value=_fills(2.0))
    for _ in range(2):
        await venue.reconcile(61)
    assert (venue.booked, venue.tracked, len(venue.ledger)) == (2.0, False, 1)


@pytest.mark.parametrize("listed", [True, False], ids=["cancelled", "not-listed"])
async def test_list_that_may_lack_a_fill_books_but_closes_nothing(
    venue: _Venue, listed: bool
) -> None:
    """Book the known part of an incomplete list, and wait for a complete one.

    Given: A cancelled order without a filled quantity, or one that Kraken no longer lists, and
        a list with a fill of 0.5 and another row that doesn't name its order.
    When: The review is over, and the list then shows that row as a fill of the order.
    Then: Until then 0.5 is booked and the order still tracked. In the end both are booked once.
    """
    if listed:
        venue.library.get_orders_status.return_value = _cancelled_status(2.0, None)
    venue.library.get_fills.return_value = _incomplete_fills(0.5, 1.5)
    await venue.cancel()
    for _ in range(7):
        await venue.reconcile(61)
    assert (venue.booked, venue.tracked) == (0.5, True)
    venue.library.get_fills.return_value = _fills(0.5, 1.5)
    for _ in range(2):
        await venue.reconcile(61)
    assert (venue.booked, venue.tracked, len(venue.ledger)) == (2.0, False, 2)


async def test_second_look_at_the_list_must_be_complete_too(venue: _Venue) -> None:
    """Don't call a repeated quantity final if the list has got an unknown row meanwhile.

    Given: A part of 0.5 that is booked after the first read.
    When: The next read repeats it, but the list then shows another row without its order.
    Then: The order stays tracked without a proven quantity.
    """
    await venue.cancel()
    venue.library.get_fills.return_value = _fills(0.5)
    await venue.reconcile(61)
    venue.library.get_fills.side_effect = chain([_fills(0.5)], repeat(_incomplete_fills(0.5, 1.5)))
    await venue.reconcile(61)
    assert (venue.booked, venue.tracked, venue.pending.cancel_proven_filled) == (0.5, True, None)


async def test_first_empty_list_after_an_outage_does_not_close_the_order(venue: _Venue) -> None:
    """Wait for a second answer after an outage at the end of the review.

    Given: Empty answers until the list of fills fails at the end of the review.
    When: The list answers again and is still empty.
    Then: The first answer leaves the order tracked, and the second closes it.
    """
    await venue.cancel()
    await venue.reconcile(300)
    venue.library.get_fills.side_effect = OSError("offline")
    await venue.reconcile(61)
    assert venue.tracked
    venue.library.get_fills.side_effect = None
    await venue.reconcile(61)
    assert venue.tracked
    await venue.reconcile(61)
    assert (venue.booked, venue.tracked) == (0, False)
    assert set(venue.recorded) == {None}


async def test_contradictory_quantity_that_is_booked_proves_nothing(venue: _Venue) -> None:
    """Go on with the review when Kraken repeats the booked part without proof.

    Given: A booked 0.5 of 2.0, and a status ``CANCELLED`` that states 0.5 as filled but
        1.0 as the size.
    When: Reconciliation reads it, and the list of fills shows another 1.0 a minute later.
    Then: The order stays tracked, the 1.0 is booked once, and the order closes with 1.5.
    """
    futures = ExchangeEnum.KRAKEN_FUTURES
    venue.library.get_fills.return_value = _fills(0.5)
    assert not await venue.executor._reconcile_disappeared_order(futures, "ex-1", venue.pending)
    assert venue.booked == 0.5
    venue.library.get_orders_status.return_value = _cancelled_status(1.0, 0.5)
    assert not await venue.executor._reconcile_disappeared_order(futures, "ex-1", venue.pending)
    assert (venue.booked, venue.tracked) == (0.5, True)
    venue.library.get_orders_status.return_value = {"orders": []}
    venue.library.get_fills.return_value = _fills(0.5, 1.0)
    for _ in range(2):
        await venue.reconcile(61)
    assert (venue.booked, venue.tracked, len(venue.ledger)) == (1.5, False, 2)
    assert venue.recorded[-1] == 1.5


@pytest.mark.parametrize("stated_first", [True, False], ids=["first-read", "later-read"])
async def test_contradictory_quantity_holds_the_order_until_it_is_booked(
    venue: _Venue, stated_first: bool
) -> None:
    """Keep an order once Kraken has stated more than is booked, also without proof.

    Given: An empty list of fills, and a status ``CANCELLED`` that once states 0.5 as filled but
        1.0 as the size. In the other reads the filled quantity is missing.
    When: The review is over, and the list then shows 0.5 and 1.5.
    Then: The order was still tracked, and both fills are booked once.
    """
    futures = ExchangeEnum.KRAKEN_FUTURES
    stated, missing = _cancelled_status(1.0, 0.5), _cancelled_status(2.0, None)
    venue.library.get_orders_status.side_effect = chain(
        [stated] if stated_first else [missing, stated], repeat(missing)
    )
    assert not await venue.executor._reconcile_disappeared_order(futures, "ex-1", venue.pending)
    for _ in range(7):
        await venue.reconcile(61)
    assert (venue.booked, venue.tracked) == (0, True)
    venue.library.get_fills.return_value = _fills(0.5, 1.5)
    for _ in range(2):
        await venue.reconcile(61)
    assert (venue.booked, venue.tracked, len(venue.ledger)) == (2.0, False, 2)


async def test_queued_fill_does_not_end_the_review(venue: _Venue) -> None:
    """Don't close an order because a queued fill reaches a contradictory quantity.

    Given: A streamed fill of 0.5 that couldn't be published yet, and a status ``CANCELLED``
        that states 0.5 as filled but 1.0 as the size.
    When: Reconciliation publishes it, and the list of fills shows another 1.5 a minute later.
    Then: The order stays tracked until then, and both fills are booked once.
    """
    futures = ExchangeEnum.KRAKEN_FUTURES
    with patch.object(venue.executor, "_publish_execution", AsyncMock(return_value=False)):
        await venue.stream("fill-0")
    assert list(venue.pending.unpublished_fills) == ["fill-0"]
    venue.library.get_orders_status.return_value = _cancelled_status(1.0, 0.5)
    venue.library.get_fills.return_value = _fills(0.5)
    assert not await venue.executor._reconcile_disappeared_order(futures, "ex-1", venue.pending)
    assert (venue.booked, venue.tracked) == (0.5, True)
    venue.library.get_fills.return_value = _fills(0.5, 1.5)
    for _ in range(2):
        await venue.reconcile(61)
    assert (venue.booked, venue.tracked, len(venue.ledger)) == (2.0, False, 2)


@pytest.mark.parametrize(
    ("quantity", "filled"), [(2.0, 0.0), (1.5, 0.5)], ids=["nothing", "partial"]
)
async def test_cancel_with_a_filled_quantity_closes_at_once(
    venue: _Venue, quantity: float, filled: float
) -> None:
    """Take a quantity that Kraken states as final.

    Given: A status ``CANCELLED`` that states 0 or 0.5 of 2.0 as filled.
    When: Reconciliation reads it.
    Then: The stated part is booked, and the order closes with it in the same cycle.
    """
    venue.library.get_orders_status.return_value = _cancelled_status(quantity, filled)
    venue.library.get_fills.return_value = _fills(filled) if filled else _fills()
    futures = ExchangeEnum.KRAKEN_FUTURES
    assert await venue.executor._reconcile_disappeared_order(futures, "ex-1", venue.pending)
    assert (venue.booked, venue.tracked, venue.recorded) == (filled, False, [filled])


@pytest.mark.parametrize(
    ("quantity", "filled", "verdict"),
    [(2.0, None, "unverifiable"), (1.0, 0.5, "unverifiable"), (2.0, 0.0, "terminal")],
    ids=["unknown", "contradictory", "nothing"],
)
async def test_restart_keeps_a_cancel_without_a_proven_quantity(
    venue: _Venue, quantity: float, filled: float | None, verdict: str
) -> None:
    """Don't close an order at the restart whose final fill Kraken doesn't prove.

    Given: An order for 2.0 from the database whose status is ``CANCELLED``, with a filled
        quantity that is missing, contradicts the size, or is a plain zero.
    When: The recovery asks Kraken for it.
    Then: Without proof it is unverifiable, so it stays tracked for reconciliation.
    """
    venue.library.get_orders_status.return_value = _cancelled_status(quantity, filled)
    order = cast(OrderRow, {"instrument": "BTC-USD-PERP"})
    snapshot, classification = await venue.executor._resolve_recovery_snapshot(
        "ex-1", order, {}, ExchangeEnum.KRAKEN_FUTURES
    )
    assert classification == verdict
    assert (snapshot is None) is (verdict == "unverifiable")


@pytest.mark.parametrize(
    ("venue_status", "venue_error", "allows_zero_fill"),
    [
        pytest.param("REJECTED", None, True, id="ordinary-rejected"),
        pytest.param("TRIGGER_ACTIVATION_FAILURE", None, True, id="trigger-activation-failure"),
        pytest.param("REJECTED", "REJECTED_AFTER_EXECUTION", False, id="rejected-after-execution"),
    ],
)
async def test_rejected_or_trigger_failure_executor_reconciliation_requires_proven_fill(
    venue: _Venue,
    venue_status: str,
    venue_error: str | None,
    allows_zero_fill: bool,
) -> None:
    """Retain tracking on unproven or contradictory terminal fills and settle proven ones.

    Given: A tracked 2.0-size Kraken Futures order with zero booked fills and raw
        get_orders_status replies carrying ordinary REJECTED, TRIGGER_ACTIVATION_FAILURE, or
        REJECTED with error=REJECTED_AFTER_EXECUTION.
    When: Real BaseOrderExecutor._reconcile_disappeared_order runs with filled=None, then
        reported filled=0.0 on a fresh tracked order, and then reported partial filled=0.5
        (first with unavailable fills, then with available fills).
    Then: Null filled fails the read and retains tracking without emitting expired; reported
        0.0 settles with cum_qty=0.0 for ordinary REJECTED and TRIGGER_ACTIVATION_FAILURE but
        fails closed and retains tracking for REJECTED_AFTER_EXECUTION; reported 0.5 enters
        fill-gap recovery, holds terminal while fills are unavailable, and settles with 0.5
        booked once fills arrive.
    """
    futures = ExchangeEnum.KRAKEN_FUTURES

    def status_reply(quantity: float, filled: float | None) -> dict[str, object]:
        """Build a raw Kraken Futures get_orders_status reply for the tracked order."""
        entry: dict[str, object] = {
            "status": venue_status,
            "order": {
                "orderId": "ex-1",
                "cliOrdId": "c1",
                "symbol": "PF_XBTUSD",
                "side": "buy",
                "type": "limit",
                "quantity": quantity,
                "filled": filled,
                "limitPrice": 100.0,
            },
        }
        if venue_error is not None:
            entry["error"] = venue_error
        return {"result": "success", "orders": [entry]}

    venue.library.get_orders_status.return_value = status_reply(2.0, None)
    await venue.executor._reconcile_disappeared_order(futures, "ex-1", venue.pending)
    assert venue.tracked is True
    assert venue.recorded == []
    assert venue.booked == 0.0

    zero_venue = _Venue()
    zero_venue.library.get_orders_status.return_value = status_reply(2.0, 0.0)
    await zero_venue.executor._reconcile_disappeared_order(futures, "ex-1", zero_venue.pending)
    if allows_zero_fill:
        assert zero_venue.tracked is False
        assert zero_venue.booked == 0.0
        assert zero_venue.recorded == [0.0]
    else:
        assert zero_venue.tracked is True
        assert zero_venue.booked == 0.0
        assert zero_venue.recorded == []

    venue.library.get_orders_status.return_value = status_reply(1.5, 0.5)
    venue.library.get_fills.return_value = _fills()
    assert not await venue.executor._reconcile_disappeared_order(futures, "ex-1", venue.pending)
    assert venue.tracked is True
    assert venue.recorded == []
    assert venue.booked == 0.0

    venue.library.get_fills.return_value = _fills(0.5)
    assert await venue.executor._reconcile_disappeared_order(futures, "ex-1", venue.pending)
    assert venue.tracked is False
    assert venue.booked == pytest.approx(0.5)
    assert venue.recorded == [0.5]
