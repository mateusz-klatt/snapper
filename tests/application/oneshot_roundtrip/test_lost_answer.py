"""Run the round trip through a submit whose answer never comes back (snapper#927)."""

from datetime import UTC
from datetime import datetime

import pytest
from sqlalchemy import select

from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Execution
from snapper.data.models import Order
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.errors import AmbiguousOrderSubmitError
from snapper.messaging.executors import base as executor_base
from tests.application.oneshot_roundtrip.support import QUANTITY
from tests.application.oneshot_roundtrip.support import journal
from tests.application.oneshot_roundtrip.test_config_fence import _add_catalog_scope
from tests.application.oneshot_roundtrip.test_executor_roundtrip import _RoundTrip
from tests.application.oneshot_roundtrip.test_executor_roundtrip import _roundtrip
from tests.application.oneshot_roundtrip.test_review_fixes import _ready


async def _dispatch(run: _RoundTrip, lost: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    """Send the next order and fill it, with or without an answer from the venue.

    A lost answer comes after the live fill, and later than the usual time limit for
    reports of an unknown order. A lookup by client id then finds the filled order.
    """
    index = len(run.venue.orders)
    if not lost:
        await run.outbox._dispatch_batch()
        await run.venue.fill(index, str(QUANTITY), str(QUANTITY))
        return

    async def lose(request: ExchangeOrderRequest) -> ExchangeOrderSnapshot:
        """Fill the order at the venue, report the fill and lose the answer."""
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
        run.executor._cleanup_expired_orphans()
        raise AmbiguousOrderSubmitError(request.client_order_id, request.symbol, "answer lost")

    async def find(client_order_id: str, symbol: str | None = None) -> ExchangeOrderSnapshot:
        """Return the order that the venue lists under the client id."""
        return next(
            order
            for order in run.venue.orders
            if order.client_order_id == client_order_id and order.symbol == symbol
        )

    with monkeypatch.context() as patch:
        patch.setattr(run.venue.client, "create_order", lose)
        patch.setattr(run.venue.client, "find_order_by_client_id", find)
        patch.setattr(executor_base, "_AMBIGUOUS_VERIFY_DELAYS_RESPONSE_LOST_S", (0.0,))
        await run.outbox._dispatch_batch()


@pytest.mark.parametrize(
    ("buy_lost", "sell_lost"),
    [(True, False), (False, True)],
    ids=["purchase", "sale"],
)
async def test_round_trip_survives_a_lost_answer(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, buy_lost: bool, sell_lost: bool
) -> None:
    """Finish the run although Kraken's answer to one of its orders gets lost.

    Given: A run whose purchase or sale is filled at once, but never answered.
    When: Snapper finds the order by its client id.
    Then: Both orders and both fills are stored, and the run ends as a success.
    """
    await _add_catalog_scope(repo)
    run = await _roundtrip(repo, monkeypatch)
    run.executor.orphan_ttl_seconds = 0.0
    strategy = await _ready(monkeypatch, repo, run.on_signal)
    await run.observe_venue()
    await strategy._poll_once()
    await _dispatch(run, buy_lost, monkeypatch)
    await run.reconciler._reconcile_cycle()
    await strategy._poll_once()
    await run.observe_venue()
    await strategy._poll_once()
    await _dispatch(run, sell_lost, monkeypatch)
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
