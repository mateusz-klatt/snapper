"""Keep an order whose submit was answered late or never (snapper#927)."""

import time
from unittest.mock import AsyncMock

import pytest

from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.errors import AmbiguousOrderSubmitError
from snapper.messaging.executors import base as executor_base
from snapper.messaging.executors.base import PendingOrderState
from tests.messaging.executors.test_executor_base import MergedDummyExecutor
from tests.messaging.executors.test_executor_base import _orphan_trade
from tests.messaging.executors.test_executor_base import make_order
from tests.messaging.executors.test_executor_reconciliation import _make_cmd_row
from tests.messaging.executors.test_executor_reconciliation import _make_order_snapshot
from tests.messaging.executors.test_executor_reconciliation import _make_sweep_executor


@pytest.mark.parametrize(
    ("venue_id", "age_s", "kept"),
    [
        (None, 100.0, True),
        (None, 121.0, False),
        ("ex-2", 100.0, False),
        ("ex-1", 1000.0, True),
    ],
    ids=["still-waits", "waits-too-long", "other-order", "about-to-be-booked"],
)
def test_early_fill_is_kept_while_a_submit_waits_for_its_answer(
    venue_id: str | None, age_s: float, kept: bool
) -> None:
    """Keep the report of a fill until its order can be known.

    Given: A fill for an unknown order and one submit, with or without a venue order id.
    When: Expired reports are cleaned up.
    Then: The fill outlives the usual five seconds only while the submit waits, up to two
        minutes, or once the submit turns out to be its order.
    """
    executor = MergedDummyExecutor()
    pending = PendingOrderState(request=make_order(), exchange_order_id=venue_id)
    executor.pending_orders["c1"] = pending
    fill = _orphan_trade("ex-1", "f1", cum_qty=0.1, last_qty=0.1, price=1.0)
    executor.orphaned_executions["ex-1"] = [(fill, time.monotonic() - age_s)]
    executor._cleanup_expired_orphans()
    assert ("ex-1" in executor.orphaned_executions) is kept


@pytest.mark.parametrize("answer", ["found-again", "older-listing", "no-answer"])
async def test_lookup_stops_once_another_one_has_adopted_the_order(
    monkeypatch: pytest.MonkeyPatch, answer: str
) -> None:
    """Let only one of two overlapping lookups settle an order.

    Given: A lookup that is still waiting when another one adopts the order.
    When: Its own answer arrives with the order or without it, or never arrives.
    Then: It ends as settled and neither accepts nor rejects the order again.
    """
    executor = _make_sweep_executor()
    executor._reject_verified_absent_order = AsyncMock()
    monkeypatch.setattr(executor_base, "_AMBIGUOUS_VERIFY_DELAYS_RESPONSE_LOST_S", (0.0, 0.0))
    pending = PendingOrderState(request=make_order(), submit_ambiguous=True)

    async def look(client_order_id: str, symbol: str) -> ExchangeOrderSnapshot | None:
        """Answer after the other lookup has adopted the order."""
        pending.exchange_order_id = "ex-1"
        if answer == "no-answer":
            raise TimeoutError
        return _make_order_snapshot() if answer == "found-again" else None

    executor.exchange_client.find_order_by_client_id = AsyncMock(side_effect=look)
    assert await executor._verify_ambiguous_submit(pending.request, pending, None) is True
    executor._adopt_found_order.assert_not_awaited()
    executor._reject_verified_absent_order.assert_not_awaited()


async def test_order_that_has_already_ended_is_stored_as_open() -> None:
    """Store a finished order as open until its fill is booked.

    Given: A dispatched command without an order row, whose order the venue has closed.
    When: The recovery stores the missing row.
    Then: The row starts as open, and the venue's report stays as it was.
    """
    executor = _make_sweep_executor()
    closed = _make_order_snapshot(filled=1.0, status=ExchangeOrderStatusEnum.CLOSED)
    executor.exchange_client.find_order_by_client_id = AsyncMock(return_value=closed)
    await executor._verify_one_dispatched_command(_make_cmd_row())
    stored = executor.exchange_client._log_order_to_db.await_args.args[1]
    assert stored.status == ExchangeOrderStatusEnum.OPEN and stored.id == closed.id
    assert closed.status == ExchangeOrderStatusEnum.CLOSED


@pytest.mark.parametrize("known_row", [None, 5], ids=["no-row", "row-exists"])
async def test_adoption_writes_only_a_missing_order_row(known_row: int | None) -> None:
    """Write the order row on adoption unless the tracked order already has one.

    Given: An open order found at the venue, tracked with or without its row.
    When: The order is adopted.
    Then: The row is written once at most, and before the acceptance is published.
    """
    executor = MergedDummyExecutor()
    steps: list[str] = []
    executor._repair_adopted_order_row = AsyncMock(side_effect=lambda *_: steps.append("row"))
    executor._finalize_accepted_submit = AsyncMock(
        side_effect=lambda *_, **__: steps.append("accepted")
    )
    order = make_order(client_order_id="cid-1", instrument="BTC-USD")
    pending = PendingOrderState(request=order, db_order_id=known_row)
    assert await executor._adopt_found_order(order, pending, _make_order_snapshot()) is True
    assert steps == (["row", "accepted"] if known_row is None else ["accepted"])


async def test_order_adopted_meanwhile_is_not_reported_as_unknown() -> None:
    """Send no alarm about an order that another lookup has just accepted.

    Given: A lost answer whose own lookups have found nothing.
    When: Another lookup adopts the order while the unknown state is being stored.
    Then: The order isn't published as unknown.
    """
    executor = MergedDummyExecutor()
    order = make_order(client_order_id="cid-1", instrument="BTC-USD")
    pending = PendingOrderState(request=order)
    executor.pending_orders["cid-1"] = pending
    executor._verify_ambiguous_submit = AsyncMock(return_value=False)
    executor._publish_unknown_until_confirmed = AsyncMock()

    async def store(*_: object) -> None:
        """Store the unknown state while the other lookup adopts the order."""
        pending.exchange_order_id = "ex-1"

    executor._record_submit_unknown = AsyncMock(side_effect=store)
    await executor._handle_ambiguous_submit(
        order, AmbiguousOrderSubmitError("cid-1", "BTC-USD", "answer lost")
    )
    executor._record_submit_unknown.assert_awaited_once()
    executor._publish_unknown_until_confirmed.assert_not_awaited()


async def test_adoption_waits_while_the_booked_fills_cannot_be_read() -> None:
    """Don't adopt an order as unfilled when it may have booked fills.

    Given: An order whose row exists already, and a database that can't return its fills.
    When: The order is adopted.
    Then: Nothing is accepted, and the next lookup starts from the beginning.
    """
    executor = MergedDummyExecutor()
    executor._finalize_accepted_submit = AsyncMock()
    executor._seed_adoption_watermarks = AsyncMock(return_value=False)
    order = make_order(client_order_id="cid-1", instrument="BTC-USD")
    pending = PendingOrderState(request=order, submit_ambiguous=True)

    async def bind(*_: object) -> None:
        """Bind the row that exists already."""
        pending.db_order_id = 5
        pending.published_total_record = 1.0

    executor._repair_adopted_order_row = AsyncMock(side_effect=bind)
    assert await executor._adopt_found_order(order, pending, _make_order_snapshot()) is False
    executor._finalize_accepted_submit.assert_not_awaited()
    assert pending.submit_ambiguous is True
    assert (pending.exchange_order_id, pending.db_order_id) == (None, None)
