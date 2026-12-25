"""Tests for alerting on repeated evaluator failures of live protective plans."""

from datetime import UTC
from datetime import datetime
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest

from snapper.application.plans.service import PlanExecutorService
from snapper.core.degraded_codes import DEGRADED_CODE_META_KEY
from snapper.core.degraded_codes import DEGRADED_EXIT_UNSETTLED
from snapper.core.degraded_codes import DEGRADED_REASON_META_KEY
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import ExecutionPlanStatusEnum
from snapper.core.types import HealthStatusEnum
from snapper.data.repository_types import ExecutionPlanRow
from snapper.messaging.schemas.data import TickData


def _make_protective_plan(
    *,
    plan_id: str = "plan-1",
    plan_type: str = "bracket",
    mode: ExecutionModeEnum = ExecutionModeEnum.LIVE,
) -> ExecutionPlanRow:
    """Build a minimal armed protective plan row."""
    now = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)
    return {
        "public_id": plan_id,
        "timestamp": now,
        "session_id": "s1",
        "sequence_id": 1,
        "plan_type": plan_type,
        "created_by_user_id": "user-1",
        "created_via": "api",
        "instrument_public_id": "inst-1",
        "exchange": "kraken",
        "mode": mode,
        "shard_key": "kraken.BTC-USD.live.wallet-1",
        "wallet_public_id": "wallet-1",
        "operator_public_id": "desk-1",
        "total_quantity": 1.0,
        "filled_quantity": 0.0,
        "side": "buy",
        "params": {"native_instrument": "BTC-USD", "sl_price": 95.0},
        "status": ExecutionPlanStatusEnum.ARMED,
        "created_at": now,
        "started_at": None,
        "completed_at": None,
        "last_error": None,
        "created_by_strategy": None,
        "parent_plan_public_id": None,
        "position_cycle_public_id": None,
        "expires_at": None,
        "cancel_requested_at": None,
        "last_evaluated_at": None,
        "idempotency_key": None,
        "cancel_idempotency_key": None,
    }


def _make_tick() -> TickData:
    """Build one minimal tick event for BTC-USD."""
    return TickData(
        public_id="t-1",
        timestamp=datetime(2026, 12, 25, 12, 0, tzinfo=UTC),
        session_id="s1",
        sequence_id=1,
        instrument="BTC-USD",
        exchange="kraken",
        volume=1.0,
        bid=100.0,
        ask=101.0,
        last=100.5,
    )


def _make_service(
    plan: ExecutionPlanRow, evaluator: AsyncMock
) -> tuple[PlanExecutorService, AsyncMock]:
    """Create a PlanExecutorService with a mocked heartbeat publisher."""
    with (
        patch("snapper.application.plans.service.get_settings", return_value=MagicMock()),
        patch("snapper.application.plans.service.get_repository", return_value=AsyncMock()),
    ):
        service = PlanExecutorService()
    heartbeat = AsyncMock()
    service._publish_halt_heartbeat = heartbeat
    service.plans[plan["public_id"]] = plan
    service.evaluators[plan["public_id"]] = evaluator
    return service, heartbeat


@pytest.mark.parametrize("handler", ["on_tick", "on_clock"])
async def test_live_protective_plan_alerts_after_repeated_evaluator_errors(
    handler: str,
) -> None:
    """Emit a degraded heartbeat after three consecutive evaluator failures.

    Given: An armed live protective plan whose evaluator raises on every evaluation.
    When: Three consecutive evaluations fail, a fourth fails inside the cooldown window,
        then one succeeds and three more fail.
    Then: An alert fires on failure 3 without raw exception text, stays suppressed on 4,
        resets on success, and fires again after three fresh failures.
    """
    plan = _make_protective_plan(plan_type="bracket" if handler == "on_tick" else "trailing_stop")
    evaluator = AsyncMock()
    target = getattr(evaluator, handler)
    target.side_effect = RuntimeError("secret=hidden")
    service, heartbeat = _make_service(plan, evaluator)
    now = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)

    async def invoke() -> list[object] | None:
        """Call either the tick or clock evaluator wrapper."""
        if handler == "on_tick":
            return await service._run_tick_evaluator(plan["public_id"], plan, _make_tick())
        return await service._run_clock_evaluator(plan["public_id"], plan, now)

    assert await invoke() is None
    assert await invoke() is None
    heartbeat.assert_not_awaited()

    assert await invoke() is None
    heartbeat.assert_awaited_once()
    assert heartbeat.await_args is not None
    status, meta, _ = heartbeat.await_args.args
    assert status == HealthStatusEnum.WARNING
    assert meta[DEGRADED_CODE_META_KEY] == DEGRADED_EXIT_UNSETTLED
    assert meta["plan_public_id"] == plan["public_id"]
    assert meta["handler"] == handler
    assert meta["consecutive_errors"] == 3
    assert meta["error_type"] == "RuntimeError"
    assert "hidden" not in str(meta[DEGRADED_REASON_META_KEY])

    assert await invoke() is None
    assert heartbeat.await_count == 1

    target.side_effect = None
    target.return_value = []
    assert await invoke() == []
    assert heartbeat.await_count == 2
    assert heartbeat.await_args_list[1].args[0] == HealthStatusEnum.HEALTHY

    target.side_effect = RuntimeError("secret=hidden")
    assert await invoke() is None
    assert await invoke() is None
    assert heartbeat.await_count == 2
    assert await invoke() is None
    assert heartbeat.await_count == 3
    assert heartbeat.await_args_list[2].args[0] == HealthStatusEnum.WARNING


async def test_on_clock_success_does_not_reset_on_tick_errors_or_cooldown() -> None:
    """Keep tick and clock evaluator error tracking completely independent.

    Given: An armed live bracket whose on_tick always fails and on_clock always succeeds.
    When: on_clock runs between failing on_tick calls, including after the alert fires.
    Then: on_tick still alerts on failure 3, stays suppressed on failure 4, and never
        emits a premature HEALTHY recovery heartbeat.
    """
    plan = _make_protective_plan(plan_type="bracket")
    evaluator = AsyncMock()
    evaluator.on_tick.side_effect = RuntimeError("tick boom")
    evaluator.on_clock.return_value = []
    service, heartbeat = _make_service(plan, evaluator)
    now = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)

    for _ in range(2):
        assert await service._run_tick_evaluator(plan["public_id"], plan, _make_tick()) is None
        assert await service._run_clock_evaluator(plan["public_id"], plan, now) == []
    heartbeat.assert_not_awaited()

    assert await service._run_tick_evaluator(plan["public_id"], plan, _make_tick()) is None
    assert heartbeat.await_count == 1
    assert heartbeat.await_args_list[0].args[0] == HealthStatusEnum.WARNING

    assert await service._run_clock_evaluator(plan["public_id"], plan, now) == []
    assert await service._run_tick_evaluator(plan["public_id"], plan, _make_tick()) is None
    assert heartbeat.await_count == 1

    service._halt_alert_active = True
    await service._report_unblocked({}, now)
    assert heartbeat.await_count == 1


async def test_heartbeat_construction_error_does_not_escape_evaluator() -> None:
    """Contain errors raised while building the heartbeat frame inside _publish_halt_heartbeat.

    Given: An armed live trailing stop whose evaluator fails three times and HeartbeatData
        construction raises ValueError.
    When: _run_clock_evaluator runs three times.
    Then: No exception escapes into the clock loop.
    """
    plan = _make_protective_plan(plan_type="trailing_stop")
    evaluator = AsyncMock()
    evaluator.on_clock.side_effect = RuntimeError("clock boom")
    with (
        patch("snapper.application.plans.service.get_settings", return_value=MagicMock()),
        patch("snapper.application.plans.service.get_repository", return_value=AsyncMock()),
    ):
        service = PlanExecutorService()
    service._publisher = MagicMock()
    service.plans[plan["public_id"]] = plan
    service.evaluators[plan["public_id"]] = evaluator
    now = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)

    with patch(
        "snapper.application.plans.service.HeartbeatData",
        side_effect=ValueError("bad frame"),
    ):
        for _ in range(3):
            assert await service._run_clock_evaluator(plan["public_id"], plan, now) is None
    assert service._evaluator_error_alerted_at[(plan["public_id"], "on_clock")] is not None


async def test_paper_protective_plan_evaluator_errors_do_not_alert() -> None:
    """Skip live degraded heartbeats when a paper protective plan evaluator fails.

    Given: An armed paper bracket plan whose evaluator fails three times.
    When: _run_tick_evaluator runs three times.
    Then: No degraded heartbeat is emitted.
    """
    plan = _make_protective_plan(mode=ExecutionModeEnum.PAPER)
    evaluator = AsyncMock()
    evaluator.on_tick.side_effect = RuntimeError("boom")
    service, heartbeat = _make_service(plan, evaluator)

    for _ in range(3):
        assert await service._run_tick_evaluator(plan["public_id"], plan, _make_tick()) is None
    heartbeat.assert_not_awaited()
