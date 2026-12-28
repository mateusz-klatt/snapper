"""Check which per-fill amounts survive a tracked order's cumulative watermark."""

from dataclasses import replace
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest

from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.adapters.kraken import parse_kraken_execution
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from tests.messaging.executors.test_executor_base import _durable_fill_rows
from tests.messaging.executors.test_executor_base import _ledger_executor
from tests.messaging.executors.test_executor_base import _venue_fill
from tests.messaging.executors.test_executor_base import make_order


def _trade(number: int, quantity: str, cumulative: str, cost: str) -> ExecutionUpdate:
    """Parse a private Kraken execution with the venue's own cost for this fill."""
    return parse_kraken_execution(
        {
            "order_id": "ex-1",
            "exec_id": f"fill-{number}",
            "exec_type": "trade",
            "symbol": "BTC/EUR",
            "side": "buy",
            "order_type": "limit",
            "order_status": "partially_filled",
            "timestamp": f"2026-12-28T10:00:0{number}Z",
            "last_qty": Decimal(quantity),
            "cum_qty": Decimal(cumulative),
            "last_price": Decimal("100.00"),
            "cost": Decimal(cost),
        }
    )


@pytest.mark.parametrize(
    ("cumulative", "size", "exact_size", "exact_cost"),
    [
        ("0.3", 0.2, "0.20000000", "19.99999999"),
        ("0.30000001", 0.20000001, None, None),
        ("0.4", 0.3, None, None),
    ],
    ids=["ordinary-second-fill", "one-quantum-gap", "absorbed-gap"],
)
async def test_kraken_partial_fill_persists_only_matching_venue_amounts(
    cumulative: str, size: float, exact_size: str | None, exact_cost: str | None
) -> None:
    """Preserve exact cost only when the execution covers the entire delta.

    Given: A regular Kraken order with 0.1 BTC already booked.
    When: The next fill reports 0.2 BTC and a cost distinct from price times size.
    Then: The stored row keeps both exact operands unless the cumulative includes a gap.
    """
    repo = AsyncMock(spec=SQLAlchemyRepository)
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", price=100.0)
    executor, pending, recorded = _ledger_executor(order, "kraken", repo, [], [])
    assert pending.oneshot is False
    await executor._process_execution(_trade(1, "0.1", "0.1", "10.00"))
    await executor._process_execution(_trade(2, "0.20000000", cumulative, "19.99999999"))

    assert repo.insert_execution.await_count == 2
    row = repo.insert_execution.await_args_list[1].kwargs
    assert row["exec_id"] == "fill-2"
    assert row["size"] == pytest.approx(size, abs=1e-15)
    assert _durable_fill_rows(recorded)[1]["fill_size"] == row["size"]
    assert (row["size_decimal"], row["counter_amount_decimal"]) == (exact_size, exact_cost)
    if exact_size is not None:
        assert row["size"] == float(exact_size)
        assert row["numeric_provenance"] == "venue_raw"


@pytest.mark.parametrize(
    ("quantity_text", "cumulative_text"),
    [(None, None), ("bad", None), ("0.21", None), ("0.2", "0.31")],
    ids=["missing-quantity", "invalid-quantity", "wrong-quantity", "wrong-cumulative"],
)
async def test_kraken_partial_fill_requires_consistent_decimal_evidence(
    quantity_text: str | None, cumulative_text: str | None
) -> None:
    """Keep the original cumulative delta when the venue evidence is unreliable.

    Given: Two ordinary Kraken partial fills whose float quantities appear consistent.
    When: The exact quantities are missing, malformed or contradict the reported fill.
    Then: The stored row retains the cumulative delta without claiming an exact cost.
    """
    repo = AsyncMock(spec=SQLAlchemyRepository)
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", price=100.0)
    executor, _, recorded = _ledger_executor(order, "kraken", repo, [], [])
    await executor._process_execution(_trade(1, "0.1", "0.1", "10.00"))
    second = replace(
        _trade(2, "0.2", "0.3", "19.99999999"),
        last_qty_decimal=quantity_text,
        cum_qty_decimal=cumulative_text,
    )
    await executor._process_execution(second)

    assert repo.insert_execution.await_count == 2
    row = repo.insert_execution.await_args_list[1].kwargs
    assert _durable_fill_rows(recorded)[1]["fill_size"] == row["size"] == 0.3 - 0.1
    assert row["size_decimal"] is None
    assert row["counter_amount_decimal"] is None


async def test_walutomat_keeps_the_counter_for_a_matching_poll_delta() -> None:
    """Preserve the exact opposite currency amount on a Walutomat poll.

    Given: A tracked Walutomat order with a previous fill.
    When: The next poll accounts for the whole cumulative increase.
    Then: Both exact amounts reach the execution insert.
    """
    repo = AsyncMock(spec=SQLAlchemyRepository)
    order = make_order(exchange="walutomat", instrument="EUR-PLN", mode="live")
    executor, _, _ = _ledger_executor(order, "walutomat", repo, [], [])
    await executor._process_execution(_venue_fill(order, "walutomat", "first", 0.125, 0.125))
    second = replace(
        _venue_fill(order, "walutomat", "second", 0.25, 0.375),
        last_qty_decimal="0.25",
        counter_amount_decimal="24.99",
    )
    await executor._process_execution(second)

    assert repo.insert_execution.await_count == 2
    row = repo.insert_execution.await_args_list[1].kwargs
    assert (row["size_decimal"], row["counter_amount_decimal"]) == ("0.25", "24.99")
