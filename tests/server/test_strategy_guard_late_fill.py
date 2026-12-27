"""Exercise live strategy disable after an out-of-order fill is recovered."""

from datetime import timedelta

import pytest

from tests.data.test_strategy_inventory import _AT
from tests.server import test_strategy_guard

guard_case = test_strategy_guard.case


@pytest.mark.asyncio
async def test_recovered_purchase_does_not_block_disable_after_sale(
    guard_case: test_strategy_guard.GuardCase,
) -> None:
    """Disable normally when durable venue evidence proves the sale closed the lot.

    Given: A manual sale was booked before the strategy's recovered earlier buy.
    When: Both fills have exact venue witnesses and the operator disables the strategy.
    Then: The disable succeeds without any exposure override.
    """
    await guard_case.store()
    instrument = await guard_case.ledger.instrument("BTC-EUR")
    sell = await guard_case.ledger.fill(instrument, "sell")
    buy = await guard_case.ledger.fill(
        instrument, strategy=guard_case.ledger.scope.strategy_public_id
    )
    await guard_case.ledger.witness(sell, _AT + timedelta(seconds=1))
    await guard_case.ledger.witness(buy, _AT)

    response = await guard_case.request("disable")

    assert response.status_code == 200, response.text
    assert not await guard_case.enabled()
    assert await guard_case.records() == []
