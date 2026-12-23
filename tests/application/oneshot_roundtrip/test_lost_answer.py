"""Run the round trip through a submit whose answer comes late or never (snapper#927, #961)."""

import asyncio
from datetime import UTC
from datetime import datetime

import pytest
from sqlalchemy import select

from snapper.core.types import ExchangeEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Execution
from snapper.data.models import Order
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import RecordVenueEventParams
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.errors import AmbiguousOrderSubmitError
from snapper.messaging.executors import base as executor_base
from snapper.messaging.executors.base import PendingOrderState
from tests.application.oneshot_roundtrip.support import QUANTITY
from tests.application.oneshot_roundtrip.support import journal
from tests.application.oneshot_roundtrip.test_config_fence import _add_catalog_scope
from tests.application.oneshot_roundtrip.test_executor_roundtrip import _RoundTrip
from tests.application.oneshot_roundtrip.test_executor_roundtrip import _roundtrip
from tests.application.oneshot_roundtrip.test_review_fixes import _ready


async def _dispatch(run: _RoundTrip, answer: str | None, monkeypatch: pytest.MonkeyPatch) -> None:
    """Send the next order and fill it, with a normal, a late or a lost answer.

    A late or lost answer comes after the live fill, and later than the usual time limit
    for reports of an unknown order. A lookup by client id finds an order without answer.
    The heartbeat, which drops expired reports, beats before every event that is stored.
    A kept order is accepted and filled only after the first lookups have not found it.
    """
    index = len(run.venue.orders)
    if answer is None:
        await run.outbox._dispatch_batch()
        await run.venue.fill(index, str(QUANTITY), str(QUANTITY))
        return
    store = run.executor._record_venue_event

    async def beat_and_store(params: RecordVenueEventParams) -> None:
        """Drop expired reports as the heartbeat does, then store the event."""
        run.executor._cleanup_expired_orphans()
        await store(params)

    async def answer_late(request: ExchangeOrderRequest) -> ExchangeOrderSnapshot:
        """Accept and fill the order, and answer only after the fill is reported."""
        order = await run.venue.create(request)
        await run.venue.fill(index, str(QUANTITY), str(QUANTITY))
        return order

    async def fill_unanswered(request: ExchangeOrderRequest) -> None:
        """Accept and fill the order at the venue, and report only the fill."""
        order = ExchangeOrderSnapshot(
            id=f"sim-{index + 1}",
            client_order_id=request.client_order_id,
            symbol=request.symbol,
            side=request.side,
            type=request.type,
            amount=request.amount,
            price=request.price,
            status=ExchangeOrderStatusEnum.OPEN,
            filled=0.0,
            remaining=request.amount,
            timestamp=datetime.now(UTC).timestamp(),
        )
        run.venue.orders.append(order)
        await run.venue.fill(index, str(QUANTITY), str(QUANTITY))

    kept: list[ExchangeOrderRequest] = []

    async def lose(request: ExchangeOrderRequest) -> ExchangeOrderSnapshot:
        """Lose the answer to an order that the venue fills at once or keeps waiting."""
        if answer == "kept":
            kept.append(request)
        else:
            await fill_unanswered(request)
        raise AmbiguousOrderSubmitError(request.client_order_id, request.symbol, "answer lost")

    async def find(client_order_id: str, symbol: str | None = None) -> ExchangeOrderSnapshot | None:
        """Return the order that the venue lists under the client id."""
        return next(
            (
                order
                for order in run.venue.orders
                if order.client_order_id == client_order_id and order.symbol == symbol
            ),
            None,
        )

    with monkeypatch.context() as patch:
        patch.setattr(run.executor, "_record_venue_event", beat_and_store)
        patch.setattr(run.venue.client, "create_order", answer_late if answer == "late" else lose)
        patch.setattr(run.venue.client, "find_order_by_client_id", find)
        patch.setattr(executor_base, "_AMBIGUOUS_VERIFY_DELAYS_RESPONSE_LOST_S", (0.0, 0.0, 0.0))
        await run.outbox._dispatch_batch()
        for request in kept:
            await fill_unanswered(request)
            await run.executor._resolve_ambiguous_reconciliation_batch(ExchangeEnum.KRAKEN)
        await asyncio.gather(*run.executor._background_tasks)


@pytest.mark.parametrize("answer", ["late", "lost", "kept"])
@pytest.mark.parametrize("side", ["buy", "sell"])
async def test_round_trip_survives_a_late_or_lost_answer(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, side: str, answer: str
) -> None:
    """Finish the run although Kraken's answer to one of its orders comes late or never.

    Given: A run whose purchase or sale is filled before its answer, or without any. A
        kept one isn't known to Kraken yet when Snapper asks for it.
    When: The answer arrives, or Snapper finds the order by its client id.
    Then: Both orders and both fills are stored, and the run ends as a success.
    """
    await _add_catalog_scope(repo)
    run = await _roundtrip(repo, monkeypatch)
    run.executor.orphan_ttl_seconds = 0.0
    strategy = await _ready(monkeypatch, repo, run.on_signal)
    await run.observe_venue()
    await strategy._poll_once()
    await _dispatch(run, answer if side == "buy" else None, monkeypatch)
    await run.reconciler._reconcile_cycle()
    await strategy._poll_once()
    await run.observe_venue()
    await strategy._poll_once()
    await _dispatch(run, answer if side == "sell" else None, monkeypatch)
    await run.reconciler._reconcile_cycle()
    await run.observe_venue()
    await strategy._poll_once()
    finished = await journal(repo)
    assert finished is not None and finished.incident_reason is None
    assert finished.outcome == "success"
    async with repo.session() as session:
        orders = list(
            await session.scalars(
                select(Order).where(Order.known_to == KNOWN_TO_MAX).order_by(Order.id)
            )
        )
        fills = list(await session.scalars(select(Execution).order_by(Execution.id)))
    assert [(row.side, row.status, row.filled_size) for row in orders] == [
        ("buy", "closed", float(QUANTITY)),
        ("sell", "closed", float(QUANTITY)),
    ]
    assert [row.exec_id for row in fills] == [f"sim-1:{QUANTITY}", f"sim-2:{QUANTITY}"]


async def test_order_found_again_after_its_fill_is_not_booked_twice(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Book a fill once, even if a lookup adopts its order a second time.

    Given: A purchase that is answered, filled and stored.
    When: A lookup finds the finished order again and adopts it.
    Then: There is still one fill, and the order row stays closed with its quantity.
    """
    await _add_catalog_scope(repo)
    run = await _roundtrip(repo, monkeypatch)
    strategy = await _ready(monkeypatch, repo, run.on_signal)
    await run.observe_venue()
    await strategy._poll_once()
    await run.outbox._dispatch_batch()
    (order,) = (entry.request for entry in run.executor.pending_orders.values())
    await run.venue.fill(0, str(QUANTITY), str(QUANTITY))
    assert not run.executor.pending_orders
    pending = PendingOrderState(request=order)
    run.executor.pending_orders[order.client_order_id] = pending
    assert await run.executor._adopt_found_order(order, pending, run.venue.orders[0]) is True
    async with repo.session() as session:
        (row,) = await session.scalars(select(Order).where(Order.known_to == KNOWN_TO_MAX))
        (fill,) = await session.scalars(select(Execution))
    assert (row.status, row.filled_size) == ("closed", float(QUANTITY))
    assert fill.exec_id == f"sim-1:{QUANTITY}"
