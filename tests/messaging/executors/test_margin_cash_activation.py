"""Keep Kraken account observations independent of order processing and settlement time."""

import asyncio
from dataclasses import replace
from unittest.mock import AsyncMock
from unittest.mock import call
from unittest.mock import patch

import pytest

from snapper.application.portfolio.margin_cash_poll import MarginCashPublication
from snapper.application.portfolio.margin_cash_poll import MarginCashRefresh
from snapper.messaging.executors import base
from tests.application.portfolio.test_kraken_margin_ledger_observer import _bare_kraken
from tests.application.portfolio.test_kraken_margin_ledger_observer import _executor


@pytest.mark.parametrize(("elapsed", "expected"), [(92.25, 107.75), (240, 5)])
async def test_settlement_is_part_of_the_observation_interval(
    elapsed: float, expected: float
) -> None:
    """Calculate the wait from the start of the cash account observation.

    Given: A cash poll that includes its own settlement wait or overruns the period.
    When: The supervised observer finishes that poll.
    Then: The next start stays on cadence without allowing a busy retry loop.
    """
    service = _executor()

    async def poll() -> MarginCashPublication:
        service.running = False
        return MarginCashPublication(True)

    with (
        patch.object(service, "_observe_account_once", side_effect=poll),
        patch.object(base, "time") as clock,
        patch.object(base.asyncio, "sleep", new_callable=AsyncMock) as sleep,
    ):
        clock.monotonic.side_effect = [1000, 1000 + elapsed]
        await service._account_observer_handler()
    sleep.assert_awaited_once_with(expected)
    assert service._task_last_pass["account_observer"] == 1000 + elapsed


def test_margin_watch_retains_orders_but_ledger_gets_a_new_generation() -> None:
    """Keep the original generation even after a completed order.

    Given: The account observer started before an order and no command remains in flight.
    When: The independent ledger pass asks for its own order guard.
    Then: The original capture remains interrupted and the ledger can run on the same key.
    """
    service = _executor()
    client = _bare_kraken()
    service.exchange_client = client
    assert service._margin_cash_watch(client, "live") is None
    service._portfolio_reconciliation_dispatch_open = True
    assert service._margin_cash_watch(client, "paper") is None
    watch = service._margin_cash_watch(client, "live")
    assert watch is not None
    assert not watch.order_changed()
    service._order_generation += 1
    assert watch.order_changed()
    assert not watch.new_ledger_guard()()
    first = watch.next_evaluation()
    second = watch.next_evaluation()
    assert first[0] == second[0] and first[1] < second[1]


@pytest.mark.parametrize("event", ["client", "key", "wallet", "close", "shutdown"])
def test_new_ledger_guard_cannot_adopt_another_executor_scope(event: str) -> None:
    """Refuse a new generation if it would replace the original client or key.

    Given: The balance was read through the original credential.
    When: The client, credential, wallet or executor lifetime changes.
    Then: Neither capture nor a later ledger read uses the changed scope.
    """
    service = _executor()
    client = _bare_kraken()
    service.exchange_client = client
    service._portfolio_reconciliation_dispatch_open = True
    watch = service._margin_cash_watch(client, "live")
    assert watch is not None and watch.credential is not None
    if event == "client":
        service.exchange_client = _bare_kraken()
    elif event == "key":
        service._credential_version = replace(watch.credential, public_id="other")
    elif event == "wallet":
        service.wallet_public_id = "other"
    elif event == "close":
        service._portfolio_reconciliation_dispatch_open = False
    else:
        service.running = False
    assert watch.order_changed()
    assert watch.new_ledger_guard()()


@pytest.mark.parametrize("event", ["other_method", "preserved", "unknown_commit"])
async def test_only_a_different_method_can_invoke_the_generic_dispatcher(event: str) -> None:
    """Keep ambiguous commit errors and skipped polls from competing for the snapshot.

    Given: A Kraken poll with the ordinary snapshot already saved.
    When: Cash dispatch selects another method, preserves evidence or loses a commit reply.
    Then: Only a different method schedules generic reconciliation and a second path to ingestion.
    """
    service = _executor()
    service.exchange_client = _bare_kraken()
    service._portfolio_reconciliation_dispatch_open = True
    with (
        patch.object(base, "run_margin_cash_poll") as run,
        patch.object(service, "_schedule_account_state_changed") as notify,
        patch.object(service, "_schedule_portfolio_reconciliation") as dispatch,
        patch.object(service, "_observe_kraken_margin_ledger") as ledger,
        patch.object(service, "_schedule_portfolio_drift_notification") as drift,
    ):
        if event == "unknown_commit":
            run.side_effect = TimeoutError("private response text")
        else:
            run.return_value = None if event == "other_method" else MarginCashPublication(False)
        result = await service._observe_account_once()
        assert result == (None if event == "other_method" else MarginCashPublication(False))
    assert dispatch.call_count == ledger.await_count == int(event == "other_method")
    assert notify.call_count == 1 and notify.call_args.kwargs["kind"] == "snapshot"
    drift.assert_not_called()
    assert service._portfolio_reconciliation_failure_count == int(event == "unknown_commit")
    if event == "unknown_commit":
        assert service._last_portfolio_reconciliation_error == "TimeoutError"


async def test_one_refresh_per_streak_with_normal_cadence_after_recovery() -> None:
    """Keep long outages and slow polls from producing repeated fast attempts.

    Given: A run of failures, a second brief outage and a slow inconclusive poll.
    When: Each call finishes and only the observer controls the next start.
    Then: The first miss in each run shortens the wait and overruns keep the minimum pause.
    """
    service = _executor()
    refresh = AsyncMock(spec=MarginCashRefresh, repository=service.repository)
    refresh.allowed.return_value = True
    missed = MarginCashPublication(False, refresh=refresh)
    healthy = MarginCashPublication(True)
    results = [missed, missed, missed, healthy, missed, healthy, missed]
    elapsed = iter([83, 83, 83, 83, 83, 83, 199])
    now = 0.0
    starts: list[float] = []

    async def poll() -> MarginCashPublication:
        nonlocal now
        starts.append(now)
        now += next(elapsed)
        return results.pop(0)

    async def pause(seconds: float) -> None:
        nonlocal now
        now += seconds
        service.running = bool(results)

    with (
        patch.object(service, "_observe_account_once", side_effect=poll),
        patch.object(base, "time") as clock,
        patch.object(base.asyncio, "sleep", side_effect=pause),
    ):
        clock.monotonic.side_effect = lambda: now
        await service._account_observer_handler()
    assert starts == [0, 93, 293, 493, 693, 786, 986]
    assert now == 1190
    assert refresh.allowed.await_count == 2
    assert service._task_last_pass["account_observer"] == 1185


@pytest.mark.parametrize("event", ["order", "timeout", "cancellation"])
async def test_veto_preserves_normal_start_and_cancellation_propagates(event: str) -> None:
    """Leave no second scheduler when an early observation is no longer safe.

    Given: An observer that completed a transiently failed cycle in 83 seconds.
    When: Its guard vetoes a refresh, times out or is cancelled.
    Then: Only the remaining interval is slept on veto and cancellation exits immediately.
    """
    service = _executor()
    refresh = AsyncMock(spec=MarginCashRefresh, repository=service.repository)
    refresh.allowed.return_value = False
    if event == "timeout":
        refresh.allowed.side_effect = TimeoutError("private response")
    elif event == "cancellation":
        refresh.allowed.side_effect = asyncio.CancelledError

    async def pause(seconds: float) -> None:
        if seconds > 10:
            service.running = False

    with (
        patch.object(
            service,
            "_observe_account_once",
            return_value=MarginCashPublication(False, refresh=refresh),
        ) as poll,
        patch.object(base, "time") as clock,
        patch.object(base.asyncio, "sleep", side_effect=pause) as sleep,
        patch.object(base, "logger") as log,
    ):
        clock.monotonic.side_effect = [1000, 1083, 1095]
        if event == "cancellation":
            with pytest.raises(asyncio.CancelledError):
                await service._account_observer_handler()
            sleep.assert_awaited_once_with(10)
        else:
            await service._account_observer_handler()
            assert sleep.await_args_list == [call(10), call(105)]
    poll.assert_awaited_once_with()
    assert service._account_observer_failure_count == 0
    if event == "timeout":
        log.warning.assert_called_once_with("Kraken cash refresh check failed ({})", "TimeoutError")
