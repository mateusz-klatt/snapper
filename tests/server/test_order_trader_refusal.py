"""Refuse REST manual orders at once when the local trader refuses them until a restart."""

from datetime import UTC
from datetime import datetime
from typing import Any
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from snapper.application.engine.service import compute_shard_key
from snapper.application.engine.trader import TraderCoordinator
from snapper.application.process_manager.launcher import TRADER_COORDINATOR_PROCESS
from snapper.application.process_manager.launcher import ProcessLauncherService
from snapper.application.process_manager.models import ProcessInstanceInfo
from snapper.application.process_manager.models import RegisterableProcess
from snapper.application.trade.command_request import parse_shard_key
from snapper.core.partitioning import ShardOwnership
from snapper.core.types import ExecutionMode
from snapper.core.types import OrderExchange
from snapper.messaging.schemas.data import HeartbeatData
from snapper.server.app import create_app
from tests.application.engine import test_manual_fill_owner as engine_fixtures
from tests.application.engine.test_named_order_refusal import ALL_ORDERS
from tests.application.engine.test_named_order_refusal import REFUSALS
from tests.server.test_order_routes import _arm_execution_venue
from tests.server.test_order_routes import _cancel_order_body
from tests.server.test_order_routes import _claimed_outcome
from tests.server.test_order_routes import _create_client
from tests.server.test_order_routes import _create_order_body
from tests.server.test_order_routes import _create_order_repo
from tests.server.test_order_routes import _make_plan_row

coordinator = engine_fixtures.coordinator


def _shard_key(
    *,
    exchange: OrderExchange = "kraken",
    instrument: str = "BTC-USD",
    mode: ExecutionMode = "live",
    wallet_public_id: str = "wallet-1",
) -> str:
    """Compute the manual-order shard key matching REST order admission."""
    return compute_shard_key(
        instrument=instrument,
        exchange=exchange,
        mode=mode,
        wallet_public_id=wallet_public_id,
        strategy_tag=None,
    )


def _arm_refusal(
    coord: TraderCoordinator,
    scope: str,
    *,
    exchange: OrderExchange = "kraken",
    instrument: str = "BTC-USD",
    mode: ExecutionMode = "live",
) -> str:
    """Put the trader into one of its three refusal states and return the shard key."""
    coord._lifetime.workers = [MagicMock()]
    shard = _shard_key(
        exchange=exchange,
        instrument=instrument,
        mode=mode,
        wallet_public_id="wallet-1",
    )
    if scope == "global":
        coord._recovery_certification_failed = True
    elif scope == "fill":
        coord._unowned_fill_scopes.add((exchange, instrument))
    else:
        parsed = parse_shard_key(shard)
        assert parsed is not None
        coord._failed_recovery_shard_prefixes.add(parsed[:4])
    return shard


def _launcher_with_trader(trader: RegisterableProcess | None) -> ProcessLauncherService:
    """Create an in-process launcher hosting the supplied trader, if any."""
    launcher = ProcessLauncherService(MagicMock(server_api_only=False))
    if trader is not None:
        launcher.started_processes[TRADER_COORDINATOR_PROCESS] = trader
    return launcher


def _client_with_process_factory(repo: AsyncMock, process_factory: object) -> TestClient:
    """Create a REST order test client with ``app.state.process_factory`` attached."""
    client = _create_client(repo)
    app = cast(FastAPI, client.app)
    app.state.process_factory = process_factory
    return client


def _post_with_factory(
    repo: AsyncMock,
    process_factory: object,
    path: str,
    body: dict[str, Any],
) -> Any:
    """POST a JSON body through a slim order client and close it cleanly."""
    client = _client_with_process_factory(repo, process_factory)
    try:
        return client.post(path, json=body)
    finally:
        client.close()


def _arm_idempotency_lookup(repo: AsyncMock, *, exists: bool) -> AsyncMock:
    """Stub ``repo.session()`` so idempotency lookup reports whether a plan exists."""
    session = AsyncMock()
    session.scalar.return_value = 1 if exists else None
    cm = AsyncMock()
    cm.__aenter__.return_value = session
    cm.__aexit__.return_value = None
    repo.session = MagicMock(return_value=cm)
    return session


@pytest.mark.parametrize(("scope", "cause"), REFUSALS)
def test_create_order_refused_immediately_with_matching_cause(
    coordinator: tuple[TraderCoordinator, MagicMock],
    scope: str,
    cause: str,
) -> None:
    """Reject a new order immediately with the exact refusal cause of the local trader.

    Given: An in-process trader that finished recovery and refuses orders for this scope.
    When: A caller posts a manual order to ``POST /api/orders``.
    Then: The endpoint returns HTTP 422 with ``trader_refusing_orders``, the exact cause
        from ``_command_refusal``, and writes no execution plan or trade command.
    """
    coord, _publisher = coordinator
    shard = _arm_refusal(coord, scope)
    cmd = engine_fixtures._command(exchange="kraken", instrument="BTC-USD")
    cmd["shard_key"] = shard
    assert coord._command_refusal(cmd) == cause

    repo = _create_order_repo()
    response = _post_with_factory(
        repo, _launcher_with_trader(coord), "/api/orders", _create_order_body()
    )

    assert response.status_code == 422
    assert response.json()["detail"] == {
        "error_code": "trader_refusing_orders",
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "reason": cause,
    }
    repo.insert_execution_plan.assert_not_awaited()
    repo.insert_trade_command.assert_not_awaited()
    repo.session.assert_not_called()


@pytest.mark.parametrize(("scope", "cause"), REFUSALS[1:])
def test_create_order_paper_on_kraken_checks_resolved_paper_venue(
    coordinator: tuple[TraderCoordinator, MagicMock],
    scope: str,
    cause: str,
) -> None:
    """Consult the local trader with the resolved paper venue and paper shard key.

    Given: A trader refusing a paper-venue market or shard while a caller submits
        ``exchange="kraken"`` with ``mode="paper"``.
    When: The order reaches ``POST /api/orders``.
    Then: Admission checks ``execution_exchange="paper"`` and refuses with HTTP 422.
    """
    coord, _publisher = coordinator
    _arm_refusal(coord, scope, exchange="paper", instrument="BTC-USD", mode="paper")

    repo = _create_order_repo()
    _arm_execution_venue(repo, is_paper=True, credential_exchanges=("paper",))
    body = _create_order_body()
    body["payload"]["mode"] = "paper"

    response = _post_with_factory(repo, _launcher_with_trader(coord), "/api/orders", body)

    assert response.status_code == 422
    assert response.json()["detail"] == {
        "error_code": "trader_refusing_orders",
        "exchange": "paper",
        "instrument": "BTC-USD",
        "reason": cause,
    }
    repo.insert_execution_plan.assert_not_awaited()
    repo.insert_trade_command.assert_not_awaited()
    repo.session.assert_not_called()


@pytest.mark.parametrize(
    ("exists", "expected_status", "expected_detail"),
    [
        (
            True,
            409,
            {
                "error_code": "idempotency_key_reused",
                "message": "Idempotency key already used",
            },
        ),
        (
            False,
            422,
            {
                "error_code": "trader_refusing_orders",
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "reason": ALL_ORDERS,
            },
        ),
    ],
)
def test_create_order_checks_idempotency_key_before_trader_refusal(
    coordinator: tuple[TraderCoordinator, MagicMock],
    exists: bool,
    expected_status: int,
    expected_detail: dict[str, str],
) -> None:
    """Report reused idempotency keys before refusing orders from the local trader.

    Given: A local trader refusing all new orders and a request carrying an
        idempotency key that either matches a current execution plan or does not.
    When: A caller posts the manual order to ``POST /api/orders``.
    Then: An existing key returns HTTP 409 ``idempotency_key_reused`` while a
        fresh key returns HTTP 422 ``trader_refusing_orders`` without writes.
    """
    coord, _publisher = coordinator
    _arm_refusal(coord, "global")
    repo = _create_order_repo()
    session = _arm_idempotency_lookup(repo, exists=exists)
    body = _create_order_body()
    body["payload"]["idempotency_key"] = "retry-key-1"

    response = _post_with_factory(repo, _launcher_with_trader(coord), "/api/orders", body)

    assert response.status_code == expected_status
    assert response.json()["detail"] == expected_detail
    session.scalar.assert_awaited_once()
    repo.insert_execution_plan.assert_not_awaited()
    repo.insert_trade_command.assert_not_awaited()


def test_create_order_allowed_before_recovery_finishes(
    coordinator: tuple[TraderCoordinator, MagicMock],
) -> None:
    """Do not refuse at the API boundary while startup recovery has not started workers.

    Given: A local trader whose recovery flag is set before workers have started.
    When: A caller posts a manual order to ``POST /api/orders``.
    Then: The order is accepted and persisted normally.
    """
    coord, _publisher = coordinator
    _arm_refusal(coord, "global")
    coord._lifetime.workers = []

    repo = _create_order_repo()
    response = _post_with_factory(
        repo, _launcher_with_trader(coord), "/api/orders", _create_order_body()
    )

    assert response.status_code == 200
    repo.insert_execution_plan.assert_awaited_once()
    repo.insert_trade_command.assert_awaited_once()


def test_create_order_respects_shard_ownership(
    coordinator: tuple[TraderCoordinator, MagicMock],
) -> None:
    """Only refuse shards owned by this trader instance.

    Given: A refusing trader configured with a two-instance shard partition.
    When: A manual order targets a shard owned by the other instance vs. this instance.
    Then: The foreign shard is accepted, and the locally owned shard is refused with 422.
    """
    coord, _publisher = coordinator
    shard = _arm_refusal(coord, "global")
    owner_id = 0 if ShardOwnership(instance_id=0, instance_count=2).owns(shard) else 1
    foreign_id = 1 - owner_id

    coord._ownership = ShardOwnership(instance_id=foreign_id, instance_count=2)
    repo_foreign = _create_order_repo()
    foreign_resp = _post_with_factory(
        repo_foreign, _launcher_with_trader(coord), "/api/orders", _create_order_body()
    )
    assert foreign_resp.status_code == 200
    repo_foreign.insert_trade_command.assert_awaited_once()

    coord._ownership = ShardOwnership(instance_id=owner_id, instance_count=2)
    repo_local = _create_order_repo()
    local_resp = _post_with_factory(
        repo_local, _launcher_with_trader(coord), "/api/orders", _create_order_body()
    )
    assert local_resp.status_code == 422
    assert local_resp.json()["detail"]["reason"] == ALL_ORDERS
    repo_local.insert_trade_command.assert_not_awaited()


@pytest.mark.parametrize("scope", ["fill", "shard"])
def test_create_order_for_other_market_allowed_under_single_market_refusal(
    coordinator: tuple[TraderCoordinator, MagicMock],
    scope: str,
) -> None:
    """Allow orders on healthy markets when only another market is refused.

    Given: A trader refusing ETH-USD due to an unassigned fill or failed shard recovery.
    When: A caller posts an order for BTC-USD.
    Then: The BTC-USD order succeeds with HTTP 200.
    """
    coord, _publisher = coordinator
    _arm_refusal(coord, scope, instrument="ETH-USD")

    repo = _create_order_repo()
    response = _post_with_factory(
        repo, _launcher_with_trader(coord), "/api/orders", _create_order_body()
    )

    assert response.status_code == 200
    repo.insert_trade_command.assert_awaited_once()


def test_create_order_by_hand_passes_while_the_trader_holds_back_strategies(
    coordinator: tuple[TraderCoordinator, MagicMock],
) -> None:
    """Hold back strategies only when an executor recommends a halt for its wallet.

    An order by hand can be the way out of a position. It waits for the executor instead.

    Given: A trader that has finished its recovery and knows a market of a wallet. The
        executor of that wallet recommends a halt, because its start takes too long.
    When: Somebody places an order by hand on this market.
    Then: The market is halted for strategies. The order is stored with HTTP 200, and the
        trader has no reason to refuse its command.
    """
    coord, _publisher = coordinator
    coord._lifetime.workers = [MagicMock()]
    wallet = "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa"
    shard = _shard_key(wallet_public_id=wallet)
    coord.trade_service.get_position(shard)
    unfinished_start = HeartbeatData(
        public_id="heartbeat",
        timestamp=datetime.now(UTC),
        session_id="executor",
        sequence_id=1,
        component="executor.kraken",
        sequence=1,
        status="error",
        lag_ms=75_000,
        meta={"venue_health_halt_recommended": True, "venue_health_recovered": False},
    )
    coord._handle_executor_heartbeat(
        "system.heartbeats.executor.kraken.aaaaaaaaaaaa", unfinished_start.to_json().encode()
    )
    assert coord.trade_service.is_halted(shard)

    repo = _create_order_repo()
    _arm_execution_venue(repo, wallet_public_id=wallet)
    body = _create_order_body()
    body["payload"]["wallet_public_id"] = wallet
    response = _post_with_factory(repo, _launcher_with_trader(coord), "/api/orders", body)

    assert response.status_code == 200, response.json()
    repo.insert_trade_command.assert_awaited_once()
    command = engine_fixtures._command(exchange="kraken", instrument="BTC-USD")
    command["shard_key"] = shard
    assert coord._command_refusal(command) is None


def test_create_order_falls_through_when_no_local_trader_refuses(
    coordinator: tuple[TraderCoordinator, MagicMock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Accept orders when there is no local refusing trader or reading its state fails.

    Given: Missing ``process_factory``, a mock ``process_factory``, a launcher with no
        trader, a subprocess ``ProcessInstanceInfo``, a healthy trader, and a trader
        whose ``order_refusal_reason`` raises an exception.
    When: A caller submits a manual order in each configuration.
    Then: Every request succeeds with HTTP 200 without crashing admission.
    """
    remote = ProcessInstanceInfo(
        name=TRADER_COORDINATOR_PROCESS,
        pid=1,
        started_at=datetime.now(UTC),
        config={},
        process=MagicMock(),
    )
    assert (
        remote.order_refusal_reason(
            exchange="kraken",
            instrument="BTC-USD",
            shard_key=_shard_key(),
        )
        is None
    )

    healthy_coord, _publisher = coordinator
    healthy_coord._lifetime.workers = [MagicMock()]

    broken_launcher = _launcher_with_trader(healthy_coord)
    boom = MagicMock(side_effect=RuntimeError("boom"))

    cases: list[tuple[object, bool]] = [
        (None, False),
        (MagicMock(), False),
        (_launcher_with_trader(None), False),
        (_launcher_with_trader(remote), False),
        (_launcher_with_trader(healthy_coord), False),
        (broken_launcher, True),
    ]
    for factory, break_reader in cases:
        repo = _create_order_repo()
        with monkeypatch.context() as patcher:
            if break_reader:
                patcher.setattr(healthy_coord, "order_refusal_reason", boom)
            response = _post_with_factory(repo, factory, "/api/orders", _create_order_body())
        assert response.status_code == 200
        repo.insert_trade_command.assert_awaited_once()
    boom.assert_called_once()


def test_cancel_order_allowed_while_trader_refuses_all_orders(
    coordinator: tuple[TraderCoordinator, MagicMock],
) -> None:
    """Keep order cancellation available while the trader refuses new orders.

    Given: A local trader refusing all new orders until a restart.
    When: A caller cancels an active execution plan via ``POST /api/orders/{id}/cancel``.
    Then: Cancellation succeeds with HTTP 200 and transitions to ``cancel_requested``.
    """
    coord, _publisher = coordinator
    _arm_refusal(coord, "global")

    active_row = _make_plan_row(status="active")
    cancel_requested_row = _make_plan_row(status="cancel_requested")
    repo = AsyncMock()
    repo.get_execution_plan = AsyncMock(side_effect=[active_row, cancel_requested_row])
    repo.claim_execution_plan_cancel = AsyncMock(
        return_value=_claimed_outcome(cancel_requested_row)
    )

    response = _post_with_factory(
        repo, _launcher_with_trader(coord), "/api/orders/plan-1/cancel", _cancel_order_body()
    )

    assert response.status_code == 200
    data: dict[str, Any] = response.json()
    assert data["payload"]["status"] == "cancel_requested"


def test_create_app_binds_mcp_process_factory_getter() -> None:
    """Expose ``app.state.process_factory`` lazily to the mounted MCP sub-app.

    Given: A freshly constructed FastAPI application from :func:`create_app`.
    When: ``app.state.process_factory`` is unset and later assigned a launcher.
    Then: ``app.state.mcp_sub_app.state.process_factory_getter`` reflects both states.
    """
    app = create_app()
    getter = app.state.mcp_sub_app.state.process_factory_getter
    assert getter() is None
    launcher = _launcher_with_trader(None)
    app.state.process_factory = launcher
    assert getter() is launcher


def test_create_order_allows_live_cash_spot_sell_under_global_recovery_refusal(
    coordinator: tuple[TraderCoordinator, MagicMock],
) -> None:
    """Allow a manual Kraken Spot live cash sell through REST admission under global refusal.

    Given: A local trader whose global recovery certification latch is set.
    When: A caller posts an unlevered non-reduce-only Kraken Spot live cash sell
        for ``BTC-USD`` to ``POST /api/orders``.
    Then: REST admission agrees with ``_command_refusal`` and accepts the order
        for wallet-proved admission instead of returning HTTP 422.
    """
    coord, _publisher = coordinator
    _arm_refusal(coord, "global")
    repo = _create_order_repo()
    body = _create_order_body()
    body["payload"]["side"] = "sell"

    response = _post_with_factory(repo, _launcher_with_trader(coord), "/api/orders", body)

    assert response.status_code == 200
    repo.insert_execution_plan.assert_awaited_once()
    repo.insert_trade_command.assert_awaited_once()


@pytest.mark.parametrize(("scope", "cause"), REFUSALS[1:])
def test_create_order_keeps_scoped_refusals_for_live_cash_spot_sell(
    coordinator: tuple[TraderCoordinator, MagicMock],
    scope: str,
    cause: str,
) -> None:
    """Keep unowned-fill and failed-shard refusals active even for Kraken Spot cash sells.

    Given: A local trader with a scoped unowned-fill or failed-shard refusal on ``BTC-USD``.
    When: A caller posts a Kraken Spot live cash sell for ``BTC-USD`` to ``POST /api/orders``.
    Then: The endpoint still returns HTTP 422 ``trader_refusing_orders`` with the
        scoped refusal cause and writes nothing.
    """
    coord, _publisher = coordinator
    _arm_refusal(coord, scope)
    repo = _create_order_repo()
    body = _create_order_body()
    body["payload"]["side"] = "sell"

    response = _post_with_factory(repo, _launcher_with_trader(coord), "/api/orders", body)

    assert response.status_code == 422
    assert response.json()["detail"]["error_code"] == "trader_refusing_orders"
    assert response.json()["detail"]["reason"] == cause
    repo.insert_execution_plan.assert_not_awaited()
    repo.insert_trade_command.assert_not_awaited()


@pytest.mark.parametrize(
    "case",
    [
        ("EUR-USD", "sell", None, False, False),
        ("BTC-USD", "sell", 2, True, False),
        ("BTC-USD", "sell", None, False, True),
        ("BTC-USD", "buy", None, False, False),
    ],
)
def test_create_order_keeps_non_cash_spot_sells_refused_under_recovery_refusal(
    coordinator: tuple[TraderCoordinator, MagicMock],
    case: tuple[str, str, int | None, bool, bool],
) -> None:
    """Keep EUR-base, margin, paper, and buy orders refused at REST admission.

    Given: A local trader whose global recovery certification failed.
    When: A caller posts a non-qualifying manual order to ``POST /api/orders``.
    Then: The endpoint returns HTTP 422 ``trader_refusing_orders`` without writes.
    """
    instrument, side, leverage, reduce_only, is_paper = case
    coord, _publisher = coordinator
    _arm_refusal(coord, "global", instrument=instrument)
    repo = _create_order_repo()
    if is_paper:
        _arm_execution_venue(repo, is_paper=True, credential_exchanges=("paper",))
    body = _create_order_body()
    body["payload"]["instrument"] = instrument
    body["payload"]["side"] = side
    if is_paper:
        body["payload"]["mode"] = "paper"
    if leverage is not None:
        body["payload"]["leverage"] = leverage
    if reduce_only:
        body["payload"]["reduce_only"] = True

    response = _post_with_factory(repo, _launcher_with_trader(coord), "/api/orders", body)

    assert response.status_code == 422
    assert response.json()["detail"]["error_code"] == "trader_refusing_orders"
    assert response.json()["detail"]["reason"] == ALL_ORDERS
    repo.insert_execution_plan.assert_not_awaited()
    repo.insert_trade_command.assert_not_awaited()
