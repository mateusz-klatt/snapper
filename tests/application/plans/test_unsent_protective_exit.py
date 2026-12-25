"""A fired stop that never left ends without Kraken, whatever its plan did meanwhile."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from sqlalchemy import update

from snapper.core.types import ExecutionPlanStatusEnum
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.models import ExecutionPlan
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import TradeCommand
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.protective_plan_recovery import PROTECTIVE_DISPATCH_EXPIRED
from snapper.messaging.executors import kraken as kraken_executor
from snapper.messaging.executors.kraken import KrakenOrderExecutor
from tests.application.plans import test_protective_plan_halt_retry as plan_tests
from tests.application.plans.test_protective_plan_halt_retry import _ExitClock
from tests.application.plans.test_protective_plan_halt_retry import _FiredExit
from tests.helpers.live_halt import HALT_WALLET

fired_exit = plan_tests.fired_exit
plan_halt_repo = plan_tests.plan_halt_repo


@pytest.fixture
def kraken(fired_exit: _FiredExit, monkeypatch: pytest.MonkeyPatch) -> KrakenOrderExecutor:
    """Run the production Kraken executor on the fired stop while Kraken is down."""
    monkeypatch.setattr(kraken_executor, "datetime", _ExitClock)
    executor = KrakenOrderExecutor(HALT_WALLET)
    executor.repository = fired_exit.repo
    executor.exchange_client = fired_exit.wallet.client
    executor._credential_version = fired_exit.executor._credential_version
    executor._settings_service = MagicMock(get_setting_fresh=AsyncMock(return_value="enabled"))
    executor.settings.trade_command_dispatch_ttl_s = 30.0
    executor.running = True
    executor.msg_publisher = MagicMock(send=AsyncMock(side_effect=fired_exit.publish))
    for read in ("get_orders", "find_order_by_client_id"):
        monkeypatch.setattr(
            fired_exit.wallet.client, read, AsyncMock(side_effect=TimeoutError("venue"))
        )
    fired_exit.venue.failing = {"GetApiKeyInfo", "OpenOrders", "Balance", "OpenPositions"}
    return executor


async def _assert_first_child_retired(fired_exit: _FiredExit) -> None:
    """Require the exact local refusal, a free reservation and a released guard."""
    client_id = fired_exit.frame.client_order_id
    child = await fired_exit.repo.get_active_create_command_by_client_order_id(client_id, "kraken")
    assert child is not None
    assert child["status"] == TradeCommandStatusEnum.FAILED
    assert child["last_error"] == PROTECTIVE_DISPATCH_EXPIRED
    async with fired_exit.repo.session() as session:
        fact = await session.get(LiveWalletReservationFact, (HALT_WALLET, client_id, "closed"))
        assert fact is not None and fact.detail == {"basis": "never_sent"}
    proof = await OrderResolutionStore(fired_exit.repo).prove_and_release(
        GuardKey(HALT_WALLET, "kraken", client_id), _ExitClock.now(UTC)
    )
    assert proof.released
    fired_exit.venue.create_order.assert_not_awaited()


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
@pytest.mark.parametrize("via", ["reconcile", "stale_frame"])
async def test_unsent_stop_gets_a_replacement_after_an_outage(
    fired_exit: _FiredExit, kraken: KrakenOrderExecutor, via: str
) -> None:
    """A lost stop is replaced as soon as Kraken can be read again.

    Given: A fired stop whose only frame was lost, and a Kraken that answers nothing.
    When: The executor reconciles or sees the stale frame, and Kraken then recovers.
    Then: The first child is retired without a lookup and exactly one new child is placed.
    """
    _ExitClock.elapsed = timedelta(seconds=200 if via == "reconcile" else 40)
    if via == "reconcile":
        with pytest.raises(TimeoutError, match="venue"):
            await kraken._reconcile_with_exchange()
    else:
        assert await kraken._reject_if_stale(fired_exit.frame)
    await _assert_first_child_retired(fired_exit)

    fired_exit.venue.failing.clear()
    await fired_exit.wallet.refresh()
    await plan_tests._assert_single_replacement(fired_exit)


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
async def test_unsent_stop_of_a_cancelled_plan_ends_with_its_plan(
    fired_exit: _FiredExit, kraken: KrakenOrderExecutor
) -> None:
    """Cancelling a fired stop that never left frees its position for another exit.

    Given: A fired stop whose only frame was lost, and a plan that the owner then cancelled.
    When: The executor reconciles while Kraken answers nothing, and the plan service restarts.
    Then: The child is retired, the plan ends without a replacement and nothing is sent.
    """
    now = datetime.now(UTC)
    claim = await fired_exit.repo.claim_execution_plan_cancel(
        fired_exit.plan_id, str(uuid7()), now, str(uuid7()), 1, now
    )
    assert claim["outcome"] == "claimed" and claim["plan"] is not None
    assert claim["plan"]["status"] == ExecutionPlanStatusEnum.CANCEL_REQUESTED
    _ExitClock.elapsed = timedelta(seconds=200)

    with pytest.raises(TimeoutError, match="venue"):
        await kraken._reconcile_with_exchange()

    await _assert_first_child_retired(fired_exit)
    await fired_exit.restart_plans()
    await fired_exit.recover_at_market_price()
    plan = await fired_exit.repo.get_execution_plan(fired_exit.plan_id, as_of=None)
    assert plan is not None and plan["status"] == ExecutionPlanStatusEnum.FAILED
    assert len(await fired_exit.children()) == 1
    fired_exit.venue.create_order.assert_not_awaited()


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
async def test_unsent_stop_that_its_plan_disowns_is_reported(
    fired_exit: _FiredExit, kraken: KrakenOrderExecutor, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stop that no plan takes back frees its coin and stays visible to the operator.

    Given: A fired stop whose only frame was lost, and a plan that already counts a fill.
    When: The step for unsent orders runs twice.
    Then: The reservation closes once, each pass warns, and no refusal is recorded or published.
    """
    client_id = fired_exit.frame.client_order_id
    async with fired_exit.repo.session() as session:
        await session.execute(
            update(ExecutionPlan)
            .where(ExecutionPlan.public_id == fired_exit.plan_id)
            .values(filled_quantity=0.001)
        )
        await session.commit()
    _ExitClock.elapsed = timedelta(seconds=200)
    log = MagicMock()
    monkeypatch.setattr(kraken_executor, "logger", log)

    for _ in range(2):
        await kraken._end_unsent_orders()

    warnings = [call.args for call in log.warning.call_args_list]
    assert (
        warnings
        == [("Protective Kraken order {} never left, but its plan can't take it back", client_id)]
        * 2
    )
    async with fired_exit.repo.session() as session:
        fact = await session.get(LiveWalletReservationFact, (HALT_WALLET, client_id, "closed"))
        assert fact is not None and fact.detail == {"basis": "never_sent"}
    child = await fired_exit.repo.get_active_create_command_by_client_order_id(client_id, "kraken")
    assert child is not None and child["status"] == TradeCommandStatusEnum.DISPATCHED
    assert not await fired_exit.repo.has_order_submit_evidence(
        GuardKey(HALT_WALLET, "kraken", client_id)
    )
    fired_exit.venue.create_order.assert_not_awaited()


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
@pytest.mark.parametrize(
    "cancelled_status",
    [ExecutionPlanStatusEnum.CANCELLED, ExecutionPlanStatusEnum.CANCEL_REQUESTED],
)
async def test_unlinked_unsent_stop_of_a_cancelled_plan_retires_and_releases_guard(
    fired_exit: _FiredExit,
    kraken: KrakenOrderExecutor,
    cancelled_status: ExecutionPlanStatusEnum,
) -> None:
    """An unlinked initial stop whose plan was cancelled retires and frees its guard.

    Given: A fired initial stop whose parent plan was cancelled before linking
        ``child_client_order_ids`` into ``params``.
    When: The executor ends unsent orders after the dispatch window expires.
    Then: The reservation closes as ``never_sent``, the command transitions to
        ``FAILED`` with ``protective_dispatch_expired``, and ``OrderResolutionGuard``
        releases.
    """
    async with fired_exit.repo.session() as session:
        plan_row = await fired_exit.repo.get_execution_plan(fired_exit.plan_id, as_of=None)
        assert plan_row is not None
        unlinked_params = {
            key: value
            for key, value in plan_row["params"].items()
            if key not in ("child_client_order_ids", "child_client_order_id")
        }
        await session.execute(
            update(ExecutionPlan)
            .where(ExecutionPlan.public_id == fired_exit.plan_id)
            .values(status=cancelled_status.value, params=unlinked_params)
        )
        await session.commit()
    _ExitClock.elapsed = timedelta(seconds=200)

    await kraken._end_unsent_orders()

    await _assert_first_child_retired(fired_exit)


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
@pytest.mark.parametrize("mismatch", ["supersedes", "wrong_key", "legacy_other"])
async def test_unlinked_non_initial_stop_is_not_retired(
    fired_exit: _FiredExit,
    kraken: KrakenOrderExecutor,
    monkeypatch: pytest.MonkeyPatch,
    mismatch: str,
) -> None:
    """Only the unique initial child (index 0, non-superseding) retires when unlinked.

    Given: A cancelled plan whose unsent command is a replacement, carries a
        non-initial idempotency key, or conflicts with a legacy child link.
    When: The executor ends unsent orders.
    Then: The wallet reservation closes, the command stays ``DISPATCHED`` for
        operator inspection, and a warning is logged.
    """
    client_id = fired_exit.frame.client_order_id
    async with fired_exit.repo.session() as session:
        plan_row = await fired_exit.repo.get_execution_plan(fired_exit.plan_id, as_of=None)
        assert plan_row is not None
        unlinked_params = {
            key: value
            for key, value in plan_row["params"].items()
            if key not in ("child_client_order_ids", "child_client_order_id")
        }
        if mismatch == "legacy_other":
            unlinked_params["child_client_order_id"] = "other-legacy-child"
        await session.execute(
            update(ExecutionPlan)
            .where(ExecutionPlan.public_id == fired_exit.plan_id)
            .values(status=ExecutionPlanStatusEnum.CANCELLED.value, params=unlinked_params)
        )
        if mismatch != "legacy_other":
            command_updates: dict[str, object] = (
                {"supersedes_command_id": str(uuid7())}
                if mismatch == "supersedes"
                else {"idempotency_key": f"{fired_exit.plan_id}:1"}
            )
            await session.execute(
                update(TradeCommand)
                .where(TradeCommand.client_order_id == client_id)
                .values(**command_updates)
            )
        await session.commit()
    _ExitClock.elapsed = timedelta(seconds=200)
    log = MagicMock()
    monkeypatch.setattr(kraken_executor, "logger", log)

    await kraken._end_unsent_orders()

    assert [call.args for call in log.warning.call_args_list] == [
        ("Protective Kraken order {} never left, but its plan can't take it back", client_id)
    ]
    child = await fired_exit.repo.get_active_create_command_by_client_order_id(client_id, "kraken")
    assert child is not None and child["status"] == TradeCommandStatusEnum.DISPATCHED
