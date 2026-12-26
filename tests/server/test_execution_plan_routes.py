"""Tests for bracket execution plan REST API endpoints."""

from collections.abc import AsyncGenerator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Any
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from snapper.application.plans.service import PlanExecutorService
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.auth.dependencies import require_authentication
from snapper.auth.dependencies import validate_csrf_token
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.server._plan_route_helpers import _fresh_candle_close
from snapper.server._plan_route_helpers import _fresh_position_mark
from snapper.server._plan_route_helpers import _is_recent_evidence
from snapper.server._plan_route_helpers import live_stop_cap_warning
from snapper.server.app import create_app
from snapper.server.app import get_repository_dependency
from snapper.server.dependencies import get_caps_enforcer_dependency
from snapper.server.execution_plan_routes import _resolve_average_price


async def _noop_lifespan(_app: FastAPI) -> AsyncGenerator[None]:
    """Disable application lifespan for endpoint-only tests."""
    yield


def _ts() -> datetime:
    return datetime(2026, 4, 12, tzinfo=UTC)


def _paper_tick_route(
    *,
    instrument_public_id: str = "inst-1",
    exchange: str = "paper",
    source_exchange: str | None = "kraken",
    native_symbol: str = "BTC-USD",
    source_instrument_public_id: str | None = "src-inst-1",
) -> dict[str, Any]:
    return {
        "instrument_public_id": instrument_public_id,
        "exchange": exchange,
        "source_exchange": source_exchange,
        "native_symbol": native_symbol,
        "source_instrument_public_id": source_instrument_public_id,
    }


def _make_cycle_row(
    public_id: str = "cycle-1",
    status: str = "open",
    direction: str = "long",
    exchange: str = "paper",
    mode: str = "paper",
) -> dict[str, Any]:
    now = _ts()
    return {
        "public_id": public_id,
        "timestamp": now,
        "session_id": "s1",
        "sequence_id": 1,
        "instrument_public_id": "inst-1",
        "exchange": exchange,
        "mode": mode,
        "shard_key": f"{exchange}.BTC-USD.{mode}",
        "wallet_public_id": "wallet-1",
        "operator_public_id": None,
        "direction": direction,
        "max_qty": 1.0,
        "status": status,
        "opened_at": now,
        "closed_at": None,
        "opening_command_public_id": None,
        "closing_command_public_id": None,
    }


def _make_plan_row(
    public_id: str = "bracket-1",
    status: str = "armed",
    plan_type: str = "bracket",
    operator_public_id: str | None = None,
) -> dict[str, Any]:
    now = _ts()
    return {
        "public_id": public_id,
        "timestamp": now,
        "session_id": "s1",
        "sequence_id": 1,
        "plan_type": plan_type,
        "created_by_user_id": "test_user",
        "created_by_strategy": None,
        "created_via": "api",
        "instrument_public_id": "inst-1",
        "exchange": "paper",
        "mode": "paper",
        "shard_key": "paper.BTC-USD.paper",
        "wallet_public_id": "wallet-1",
        "operator_public_id": operator_public_id,
        "total_quantity": 1.0,
        "filled_quantity": 0.0,
        "side": "buy",
        "parent_plan_public_id": None,
        "position_cycle_public_id": "cycle-1",
        "params": {
            "native_instrument": "BTC-USD",
            "source_exchange": "kraken",
            "sl_price": 48000.0,
        },
        "status": status,
        "created_at": now,
        "started_at": None,
        "completed_at": None,
        "expires_at": None,
        "cancel_requested_at": None,
        "last_evaluated_at": None,
        "last_error": None,
        "idempotency_key": None,
    }


def _create_bracket_body(
    sl_price: float | None = 48000.0,
    tp_price: float | None = 52000.0,
) -> dict[str, Any]:
    return {
        "type": "create_bracket_command",
        "session_id": "s1",
        "sequence_id": 1,
        "public_id": "req-1",
        "timestamp": _ts().isoformat(),
        "payload": {
            "position_cycle_public_id": "cycle-1",
            "sl_price": sl_price,
            "tp_price": tp_price,
        },
    }


def _cancel_bracket_body() -> dict[str, Any]:
    return {
        "type": "cancel_bracket_command",
        "session_id": "s1",
        "sequence_id": 1,
        "public_id": "req-2",
        "timestamp": _ts().isoformat(),
        "payload": {"reason": "changed mind"},
    }


def _create_client(mock_repo: Any, principal: AuthPrincipal | None = None) -> TestClient:
    """Create test client with auth bypassed, mock repo, and mock plan executor.

    Args:
        mock_repo: Repository double backing the request.
        principal: Optional authenticated caller; defaults to an ADMIN so
            existing tests keep their unscoped behaviour.

    Returns:
        A test client wired with CSRF, auth, and repository overrides.
    """
    app = create_app()
    app.router.lifespan_context = _noop_lifespan
    mock_settings = MagicMock()
    app.state.settings = mock_settings
    app.state.rest_tracker = SequenceTracker()

    mock_executor = MagicMock()
    mock_executor._check_capabilities = AsyncMock(return_value=[])
    mock_executor._register_plan = MagicMock()
    mock_executor._unregister_plan = MagicMock()
    mock_executor._extract_child_ids = MagicMock(return_value=[])
    app.state.plan_executor = mock_executor

    def skip_csrf() -> None:
        return None

    def skip_auth() -> AuthPrincipal:
        if principal is not None:
            return principal
        return AuthPrincipal(username="test_user", role=UserRole.ADMIN)

    app.dependency_overrides[validate_csrf_token] = skip_csrf
    app.dependency_overrides[require_authentication] = skip_auth
    app.dependency_overrides[get_repository_dependency] = lambda: mock_repo
    return TestClient(app)


class TestCreateBracket:
    """Tests for POST /api/execution-plans."""

    def test_create_bracket_success(self) -> None:
        """Given valid paper cycle with kraken source, Then 200 and bound to kraken:BTC-USD."""
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=_make_cycle_row())
        repo.get_instrument_tick_route = AsyncMock(return_value=_paper_tick_route())
        repo.get_instrument_capabilities = AsyncMock(return_value=[{"supports_reduce_only": True}])
        repo.get_positions = AsyncMock(
            return_value=[
                {
                    "public_id": "pos-1",
                    "exchange": "paper",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "mode": "paper",
                    "wallet_public_id": "wallet-1",
                    "quantity": 1.0,
                    "average_price": 50000.0,
                    "position_cycle_public_id": "cycle-1",
                }
            ]
        )
        repo.insert_execution_plan = AsyncMock(return_value=(1, "bracket-1"))
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")
        repo.get_execution_plan = AsyncMock(return_value=_make_plan_row())
        client = _create_client(repo)
        response = client.post("/api/execution-plans", json=_create_bracket_body())
        assert response.status_code == 200
        data = response.json()
        assert data["payload"]["plan_type"] == "bracket"
        assert data["payload"]["status"] == "armed"
        reg_kwargs = client.app.state.plan_executor._register_plan.call_args.kwargs
        assert reg_kwargs["tick_route"].route_key == "kraken:BTC-USD"
        assert reg_kwargs["tick_route"].execution_exchange == "paper"
        client.close()

    def test_create_bracket_live_success_omits_source_exchange_param(self) -> None:
        """Live bracket omits paper source_exchange and binds directly to live venue.

        Given: an open live walutomat cycle whose DB route has source_exchange=None,
        When: POST /api/execution-plans runs,
        Then: HTTP 200 arms the bracket on walutomat:BTC-USD without source_exchange.
        """
        repo = AsyncMock()
        repo.get_user_trading_caps = AsyncMock(
            return_value={"max_order_quantity_per_instrument": None}
        )
        repo.get_position_cycle_by_public_id = AsyncMock(
            return_value=_make_cycle_row(exchange="walutomat", mode="live")
        )
        repo.get_instrument_tick_route = AsyncMock(
            return_value=_paper_tick_route(
                exchange="walutomat",
                source_exchange=None,
                source_instrument_public_id=None,
            )
        )
        repo.get_positions = AsyncMock(
            return_value=[
                {
                    "public_id": "pos-1",
                    "exchange": "walutomat",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "mode": "live",
                    "wallet_public_id": "wallet-1",
                    "quantity": 1.0,
                    "average_price": 50000.0,
                    "position_cycle_public_id": "cycle-1",
                }
            ]
        )
        repo.insert_execution_plan = AsyncMock(return_value=(1, "bracket-live"))
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")
        live_plan = _make_plan_row(public_id="bracket-live")
        live_plan["exchange"] = "walutomat"
        live_plan["mode"] = "live"
        repo.get_execution_plan = AsyncMock(return_value=live_plan)
        client = _create_client(repo)
        response = client.post("/api/execution-plans", json=_create_bracket_body())
        assert response.status_code == 200
        inserted = repo.insert_execution_plan.await_args.args[0]
        assert "source_exchange" not in inserted["params"]
        reg_kwargs = client.app.state.plan_executor._register_plan.call_args.kwargs
        assert reg_kwargs["tick_route"].route_key == "walutomat:BTC-USD"
        client.close()

    def test_create_bracket_no_legs_422(self) -> None:
        """Given both legs None, Then 422."""
        repo = AsyncMock()
        client = _create_client(repo)
        body = _create_bracket_body(sl_price=None, tp_price=None)
        response = client.post("/api/execution-plans", json=body)
        assert response.status_code == 422
        client.close()

    def test_create_bracket_closed_cycle_409(self) -> None:
        """Given closed cycle, Then 409."""
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(
            return_value=_make_cycle_row(status="closed")
        )
        client = _create_client(repo)
        response = client.post("/api/execution-plans", json=_create_bracket_body())
        assert response.status_code == 409
        client.close()

    def test_create_bracket_missing_capability_422(self) -> None:
        """Given venue without supports_reduce_only, Then 422."""
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=_make_cycle_row())
        repo.get_instrument_tick_route = AsyncMock(return_value=_paper_tick_route())
        client = _create_client(repo)
        client.app.state.plan_executor._check_capabilities = AsyncMock(
            return_value=["supports_reduce_only"]
        )
        response = client.post("/api/execution-plans", json=_create_bracket_body())
        assert response.status_code == 422
        assert "supports_reduce_only" in response.json()["detail"]
        client.close()

    def test_create_bracket_kraken_cash_refused_422_even_with_cap_row(self) -> None:
        """Given Kraken Spot cash cycle and supports_reduce_only=True row, Then 422."""
        repo = AsyncMock()
        cycle = _make_cycle_row(exchange="kraken", mode="live")
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=cycle)
        repo.get_instrument_tick_route = AsyncMock(
            return_value=_paper_tick_route(
                exchange="kraken",
                source_exchange=None,
                source_instrument_public_id=None,
            )
        )
        repo.get_instrument_capabilities = AsyncMock(return_value=[{"supports_reduce_only": True}])
        client = _create_client(repo)
        real_executor = PlanExecutorService.__new__(PlanExecutorService)
        real_executor.repository = repo
        client.app.state.plan_executor._check_capabilities = real_executor._check_capabilities
        with patch(
            "snapper.application.trade.execution_products.native_to_kraken_asset_class",
            return_value="currency",
        ):
            response = client.post("/api/execution-plans", json=_create_bracket_body())
        assert response.status_code == 422
        assert "supports_reduce_only" in response.json()["detail"]
        client.close()

    def test_create_bracket_inconsistent_mode_venue_refused_422(self) -> None:
        """Inconsistent (mode, exchange) is rejected before arming a bracket.

        Given: cycles with kraken_futures+paper and paper+live,
        When: POST /api/execution-plans runs,
        Then: HTTP 422 with error_code=inconsistent_mode_venue and no insert occurs.
        """
        for exchange, mode in (("kraken_futures", "paper"), ("paper", "live")):
            repo = AsyncMock()
            repo.get_position_cycle_by_public_id = AsyncMock(
                return_value=_make_cycle_row(exchange=exchange, mode=mode)
            )
            client = _create_client(repo)
            response = client.post("/api/execution-plans", json=_create_bracket_body())
            assert response.status_code == 422
            assert response.json()["detail"]["error_code"] == "inconsistent_mode_venue"
            repo.insert_execution_plan.assert_not_awaited()
            client.close()

    def test_create_bracket_paper_missing_source_refused_422(self) -> None:
        """Paper bracket without an active source twin cannot arm.

        Given: a paper cycle whose DB route has source_instrument_public_id=None,
        When: POST /api/execution-plans runs,
        Then: HTTP 422 with error_code=paper_source_instrument_unavailable.
        """
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=_make_cycle_row())
        repo.get_instrument_tick_route = AsyncMock(
            return_value=_paper_tick_route(source_instrument_public_id=None)
        )
        client = _create_client(repo)
        response = client.post("/api/execution-plans", json=_create_bracket_body())
        assert response.status_code == 422
        assert response.json()["detail"]["error_code"] == "paper_source_instrument_unavailable"
        repo.insert_execution_plan.assert_not_awaited()
        client.close()

    def test_create_bracket_disabled_live_execution_products_refused_422(self) -> None:
        """Live bracket refuses disabled kraken_futures and Kraken tokenized assets up front.

        Given: live cycles on kraken_futures and a Kraken tokenized asset,
        When: POST /api/execution-plans runs,
        Then: HTTP 422 refuses both before inserting any plan row.
        """
        futures_repo = AsyncMock()
        futures_repo.get_position_cycle_by_public_id = AsyncMock(
            return_value=_make_cycle_row(exchange="kraken_futures", mode="live")
        )
        futures_repo.get_instrument_tick_route = AsyncMock(
            return_value=_paper_tick_route(
                exchange="kraken_futures",
                source_exchange=None,
                native_symbol="BTC-USD-PERP",
                source_instrument_public_id=None,
            )
        )
        futures_client = _create_client(futures_repo)
        futures_resp = futures_client.post("/api/execution-plans", json=_create_bracket_body())
        assert futures_resp.status_code == 422
        assert futures_resp.json()["detail"]["error_code"] == "derivative_accounting_unavailable"
        futures_repo.insert_execution_plan.assert_not_awaited()
        futures_client.close()

        token_repo = AsyncMock()
        token_repo.get_position_cycle_by_public_id = AsyncMock(
            return_value=_make_cycle_row(exchange="kraken", mode="live")
        )
        token_repo.get_instrument_tick_route = AsyncMock(
            return_value=_paper_tick_route(
                exchange="kraken",
                source_exchange=None,
                native_symbol="AAPLX-USD",
                source_instrument_public_id=None,
            )
        )
        token_client = _create_client(token_repo)
        with patch(
            "snapper.application.trade.execution_products.native_to_kraken_asset_class",
            return_value="tokenized_asset",
        ):
            token_resp = token_client.post("/api/execution-plans", json=_create_bracket_body())
        assert token_resp.status_code == 422
        assert token_resp.json()["detail"]["error_code"] == "tokenized_unit_accounting_unavailable"
        token_repo.insert_execution_plan.assert_not_awaited()
        token_client.close()

    def test_create_bracket_duplicate_409(self) -> None:
        """Given duplicate bracket on same cycle, Then 409."""
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=_make_cycle_row())
        repo.get_instrument_tick_route = AsyncMock(return_value=_paper_tick_route())
        repo.get_positions = AsyncMock(
            return_value=[
                {
                    "public_id": "pos-1",
                    "exchange": "paper",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "mode": "paper",
                    "wallet_public_id": "wallet-1",
                    "quantity": 1.0,
                    "average_price": 50000.0,
                    "position_cycle_public_id": "cycle-1",
                }
            ]
        )
        repo.insert_execution_plan = AsyncMock(side_effect=Exception("UNIQUE constraint"))
        client = _create_client(repo)
        response = client.post("/api/execution-plans", json=_create_bracket_body())
        assert response.status_code == 409
        client.close()

    def test_create_bracket_wrong_side_sl_422(self) -> None:
        """Given SL above entry for long position, Then 422."""
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=_make_cycle_row())
        repo.get_instrument_tick_route = AsyncMock(return_value=_paper_tick_route())
        repo.get_positions = AsyncMock(
            return_value=[
                {
                    "public_id": "pos-1",
                    "exchange": "paper",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "mode": "paper",
                    "wallet_public_id": "wallet-1",
                    "quantity": 1.0,
                    "average_price": 50000.0,
                    "position_cycle_public_id": "cycle-1",
                }
            ]
        )
        client = _create_client(repo)
        body = _create_bracket_body(sl_price=51000.0, tp_price=None)
        response = client.post("/api/execution-plans", json=body)
        assert response.status_code == 422
        assert "below" in response.json()["detail"].lower()
        client.close()

    def test_create_bracket_wrong_side_tp_long_422(self) -> None:
        """Given TP below entry for long position, Then 422."""
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=_make_cycle_row())
        repo.get_instrument_tick_route = AsyncMock(return_value=_paper_tick_route())
        repo.get_positions = AsyncMock(
            return_value=[
                {
                    "public_id": "pos-1",
                    "exchange": "paper",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "mode": "paper",
                    "wallet_public_id": "wallet-1",
                    "quantity": 1.0,
                    "average_price": 50000.0,
                    "position_cycle_public_id": "cycle-1",
                }
            ]
        )
        client = _create_client(repo)
        body = _create_bracket_body(sl_price=None, tp_price=49000.0)
        response = client.post("/api/execution-plans", json=body)
        assert response.status_code == 422
        assert "above" in response.json()["detail"].lower()
        client.close()

    def test_create_bracket_wrong_side_sl_short_422(self) -> None:
        """Given SL below entry for short position, Then 422."""
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(
            return_value=_make_cycle_row(direction="short")
        )
        repo.get_instrument_tick_route = AsyncMock(return_value=_paper_tick_route())
        repo.get_positions = AsyncMock(
            return_value=[
                {
                    "public_id": "pos-1",
                    "exchange": "paper",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "mode": "paper",
                    "wallet_public_id": "wallet-1",
                    "quantity": -1.0,
                    "average_price": 50000.0,
                    "position_cycle_public_id": "cycle-1",
                }
            ]
        )
        client = _create_client(repo)
        body = _create_bracket_body(sl_price=49000.0, tp_price=None)
        response = client.post("/api/execution-plans", json=body)
        assert response.status_code == 422
        assert "above" in response.json()["detail"].lower()
        client.close()

    def test_create_bracket_wrong_side_tp_short_422(self) -> None:
        """Given TP above entry for short position, Then 422."""
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(
            return_value=_make_cycle_row(direction="short")
        )
        repo.get_instrument_tick_route = AsyncMock(return_value=_paper_tick_route())
        repo.get_positions = AsyncMock(
            return_value=[
                {
                    "public_id": "pos-1",
                    "exchange": "paper",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "mode": "paper",
                    "wallet_public_id": "wallet-1",
                    "quantity": -1.0,
                    "average_price": 50000.0,
                    "position_cycle_public_id": "cycle-1",
                }
            ]
        )
        client = _create_client(repo)
        body = _create_bracket_body(sl_price=None, tp_price=51000.0)
        response = client.post("/api/execution-plans", json=body)
        assert response.status_code == 422
        assert "below" in response.json()["detail"].lower()
        client.close()

    def test_create_bracket_zero_qty_422(self) -> None:
        """Given position with zero quantity, Then 422."""
        repo = AsyncMock()
        cycle = _make_cycle_row()
        cycle["max_qty"] = 0.0
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=cycle)
        repo.get_instrument_tick_route = AsyncMock(return_value=_paper_tick_route())
        repo.get_positions = AsyncMock(
            return_value=[
                {
                    "public_id": "pos-1",
                    "exchange": "paper",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "mode": "paper",
                    "wallet_public_id": "wallet-1",
                    "quantity": 0.0,
                    "average_price": 50000.0,
                    "position_cycle_public_id": "cycle-1",
                }
            ]
        )
        client = _create_client(repo)
        response = client.post("/api/execution-plans", json=_create_bracket_body())
        assert response.status_code == 422
        assert "direction disagrees" in response.json()["detail"].lower()
        client.close()

    def test_create_bracket_server_error_500(self) -> None:
        """Given unexpected DB error on insert, Then 500."""
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=_make_cycle_row())
        repo.get_instrument_tick_route = AsyncMock(return_value=_paper_tick_route())
        repo.get_positions = AsyncMock(
            return_value=[
                {
                    "public_id": "pos-1",
                    "exchange": "paper",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "mode": "paper",
                    "wallet_public_id": "wallet-1",
                    "quantity": 1.0,
                    "average_price": 50000.0,
                    "position_cycle_public_id": "cycle-1",
                }
            ]
        )
        repo.insert_execution_plan = AsyncMock(side_effect=RuntimeError("unexpected"))
        client = _create_client(repo)
        response = client.post("/api/execution-plans", json=_create_bracket_body())
        assert response.status_code == 500
        client.close()

    def test_create_bracket_plan_not_found_after_insert_500(self) -> None:
        """Given plan insert succeeds but get returns None, Then 500."""
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=_make_cycle_row())
        repo.get_instrument_tick_route = AsyncMock(return_value=_paper_tick_route())
        repo.get_positions = AsyncMock(
            return_value=[
                {
                    "public_id": "pos-1",
                    "exchange": "paper",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "mode": "paper",
                    "wallet_public_id": "wallet-1",
                    "quantity": 1.0,
                    "average_price": 50000.0,
                    "position_cycle_public_id": "cycle-1",
                }
            ]
        )
        repo.insert_execution_plan = AsyncMock(return_value=(1, "bracket-1"))
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")
        repo.get_execution_plan = AsyncMock(return_value=None)
        client = _create_client(repo)
        response = client.post("/api/execution-plans", json=_create_bracket_body())
        assert response.status_code == 500
        client.close()

    def test_create_bracket_no_executor_503(self) -> None:
        """Given plan_executor is None (API-only mode), Then 503."""
        repo = AsyncMock()
        client = _create_client(repo)
        client.app.state.plan_executor = None
        response = client.post("/api/execution-plans", json=_create_bracket_body())
        assert response.status_code == 503
        client.close()

    def test_create_bracket_no_position_fails_closed_422(self) -> None:
        """Given no matching position, Then 422 — never cycle.max_qty.

        PnL Phase 2 removed the peak-quantity fallback that OVERSTATED
        the position after a partial close; missing position truth now
        refuses the plan instead of guessing.
        """
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=_make_cycle_row())
        repo.get_instrument_tick_route = AsyncMock(return_value=_paper_tick_route())
        repo.get_positions = AsyncMock(return_value=[])
        client = _create_client(repo)
        response = client.post("/api/execution-plans", json=_create_bracket_body())
        assert response.status_code == 422
        assert "refusing" in response.json()["detail"].lower()
        client.close()

    def test_create_bracket_mismatched_cycle_link_fails_closed_422(self) -> None:
        """Given a position linked to a DIFFERENT open cycle, Then 422.

        The multi-cycle ambiguity (paper wallet running several
        strategy tags on one instrument) must fail closed for direct
        REST callers instead of silently sizing from the aggregate.
        """
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=_make_cycle_row())
        repo.get_instrument_tick_route = AsyncMock(return_value=_paper_tick_route())
        repo.get_positions = AsyncMock(
            return_value=[
                {
                    "public_id": "pos-1",
                    "exchange": "paper",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "mode": "paper",
                    "wallet_public_id": "wallet-1",
                    "quantity": 1.0,
                    "average_price": 50000.0,
                    "position_cycle_public_id": "cycle-other",
                }
            ]
        )
        client = _create_client(repo)
        response = client.post("/api/execution-plans", json=_create_bracket_body())
        assert response.status_code == 422
        assert "ambiguity" in response.json()["detail"].lower()
        client.close()

    def test_create_bracket_short_tp_only_success(self) -> None:
        """Given short cycle with valid TP only, Then 200 and TP is persisted."""
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(
            return_value=_make_cycle_row(direction="short")
        )
        repo.get_instrument_tick_route = AsyncMock(return_value=_paper_tick_route())
        repo.get_positions = AsyncMock(
            return_value=[
                {
                    "public_id": "pos-2",
                    "exchange": "paper",
                    "instrument": "ETH-USD",
                    "instrument_public_id": "inst-eth",
                    "mode": "paper",
                    "wallet_public_id": "wallet-1",
                    "quantity": -5.0,
                    "average_price": 2000.0,
                    "position_cycle_public_id": None,
                },
                {
                    "public_id": "pos-1",
                    "exchange": "paper",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "mode": "paper",
                    "wallet_public_id": "wallet-1",
                    "quantity": -1.0,
                    "average_price": 50000.0,
                    "position_cycle_public_id": "cycle-1",
                },
            ]
        )
        repo.insert_execution_plan = AsyncMock(return_value=(1, "bracket-1"))
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")
        plan = _make_plan_row()
        plan["side"] = "sell"
        repo.get_execution_plan = AsyncMock(return_value=plan)
        client = _create_client(repo)

        response = client.post(
            "/api/execution-plans", json=_create_bracket_body(sl_price=None, tp_price=49000.0)
        )

        assert response.status_code == 200
        plan_row = repo.insert_execution_plan.await_args.args[0]
        assert plan_row["side"] == "sell"
        assert plan_row["params"] == {
            "native_instrument": "BTC-USD",
            "source_exchange": "kraken",
            "tp_price": 49000.0,
        }
        client.close()

    def test_create_bracket_long_sl_only_success(self) -> None:
        """Given long cycle with valid SL only, Then 200 and SL is persisted."""
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=_make_cycle_row())
        repo.get_instrument_tick_route = AsyncMock(return_value=_paper_tick_route())
        repo.get_positions = AsyncMock(
            return_value=[
                {
                    "public_id": "pos-1",
                    "exchange": "paper",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "mode": "paper",
                    "wallet_public_id": "wallet-1",
                    "quantity": 1.0,
                    "average_price": 50000.0,
                    "position_cycle_public_id": "cycle-1",
                }
            ]
        )
        repo.insert_execution_plan = AsyncMock(return_value=(1, "bracket-1"))
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")
        repo.get_execution_plan = AsyncMock(return_value=_make_plan_row())
        client = _create_client(repo)

        response = client.post(
            "/api/execution-plans", json=_create_bracket_body(sl_price=49000.0, tp_price=None)
        )

        assert response.status_code == 200
        plan_row = repo.insert_execution_plan.await_args.args[0]
        assert plan_row["params"] == {
            "native_instrument": "BTC-USD",
            "source_exchange": "kraken",
            "sl_price": 49000.0,
        }
        client.close()

    def test_create_bracket_decision_logging_failure_still_returns_200(self) -> None:
        """Given decision insert fails, Then bracket creation still succeeds."""
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=_make_cycle_row())
        repo.get_instrument_tick_route = AsyncMock(return_value=_paper_tick_route())
        repo.get_positions = AsyncMock(
            return_value=[
                {
                    "public_id": "pos-1",
                    "exchange": "paper",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "mode": "paper",
                    "wallet_public_id": "wallet-1",
                    "quantity": 1.0,
                    "average_price": 50000.0,
                    "position_cycle_public_id": "cycle-1",
                }
            ]
        )
        repo.insert_execution_plan = AsyncMock(return_value=(1, "bracket-1"))
        repo.insert_execution_plan_decision = AsyncMock(side_effect=RuntimeError("decision failed"))
        repo.get_execution_plan = AsyncMock(return_value=_make_plan_row())
        client = _create_client(repo)

        response = client.post("/api/execution-plans", json=_create_bracket_body())

        assert response.status_code == 200
        client.close()


class TestCancelBracket:
    """Tests for POST /api/execution-plans/{id}/cancel."""

    def test_cancel_armed_bracket_200(self) -> None:
        """Given armed bracket (no children), Then directly cancelled."""
        repo = AsyncMock()
        repo.get_execution_plan = AsyncMock(return_value=_make_plan_row(status="armed"))
        repo.update_execution_plan_status = AsyncMock(return_value=1)
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")
        client = _create_client(repo)
        response = client.post("/api/execution-plans/bracket-1/cancel", json=_cancel_bracket_body())
        assert response.status_code == 200
        update_call = repo.update_execution_plan_status.await_args
        assert update_call[1]["new_status"] == "cancelled"
        client.close()

    def test_cancel_active_bracket_emits_cancel_commands(self) -> None:
        """Given active bracket with children, Then cancel_requested + cancel commands."""
        repo = AsyncMock()
        plan = _make_plan_row(status="active")
        plan["params"]["child_client_order_ids"] = ["cid-1"]
        repo.get_execution_plan = AsyncMock(return_value=plan)
        repo.update_execution_plan_status = AsyncMock(return_value=1)
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")
        repo.get_exchange_order_id_for_client_order_id = AsyncMock(return_value="ex-1")
        repo.insert_trade_command = AsyncMock(return_value=(1, "cmd-1"))
        client = _create_client(repo)
        client.app.state.plan_executor._extract_child_ids = MagicMock(return_value=["cid-1"])
        response = client.post("/api/execution-plans/bracket-1/cancel", json=_cancel_bracket_body())
        assert response.status_code == 200
        update_call = repo.update_execution_plan_status.await_args
        assert update_call[1]["new_status"] == "cancel_requested"
        repo.insert_trade_command.assert_awaited_once()
        client.close()

    def test_cancel_bracket_caps_violation_returns_422(self) -> None:
        """Cancel path surfaces ``CapsViolationError`` as HTTP 422.

        Given: an active bracket with a live child order and a
            stubbed enforcer whose ``guard()`` raises
            ``CapsViolationError('max_cancels_per_minute')``,
        When: the client POSTs to the cancel endpoint,
        Then: response is HTTP 422 carrying the caps_violation
            body — verifies the cap-violation branch in
            ``cancel_bracket``.
        """
        repo = AsyncMock()
        plan = _make_plan_row(status="active")
        plan["params"]["child_client_order_ids"] = ["cid-1"]
        repo.get_execution_plan = AsyncMock(return_value=plan)
        repo.update_execution_plan_status = AsyncMock(return_value=1)
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")
        repo.get_exchange_order_id_for_client_order_id = AsyncMock(return_value="ex-1")

        class _CapsGuard:
            async def __aenter__(self) -> None:
                raise CapsViolationError("max_cancels_per_minute", attempted=11.0, limit=10.0)

            async def __aexit__(self, *_args: Any) -> None:
                """No-op exit — raise happens before yield."""

        stub_enforcer = MagicMock(spec=TradingCapsEnforcer)
        stub_enforcer.guard = MagicMock(return_value=_CapsGuard())

        client = _create_client(repo)
        client.app.state.plan_executor._extract_child_ids = MagicMock(return_value=["cid-1"])
        client.app.dependency_overrides[get_caps_enforcer_dependency] = lambda: stub_enforcer
        response = client.post("/api/execution-plans/bracket-1/cancel", json=_cancel_bracket_body())
        assert response.status_code == 422
        body = response.json()
        assert body["detail"]["error_code"] == "caps_violation"
        assert body["detail"]["cap_type"] == "max_cancels_per_minute"
        client.close()

    def test_cancel_terminal_bracket_409(self) -> None:
        """Given already-terminal bracket, Then 409."""
        repo = AsyncMock()
        repo.get_execution_plan = AsyncMock(return_value=_make_plan_row(status="completed"))
        client = _create_client(repo)
        response = client.post("/api/execution-plans/bracket-1/cancel", json=_cancel_bracket_body())
        assert response.status_code == 409
        client.close()

    def test_cancel_not_found_404(self) -> None:
        """Given nonexistent bracket, Then 404."""
        repo = AsyncMock()
        repo.get_execution_plan = AsyncMock(return_value=None)
        client = _create_client(repo)
        response = client.post(
            "/api/execution-plans/nonexistent/cancel", json=_cancel_bracket_body()
        )
        assert response.status_code == 404
        client.close()

    def test_cancel_no_executor_503(self) -> None:
        """Given plan_executor is None, Then 503."""
        repo = AsyncMock()
        repo.get_execution_plan = AsyncMock(return_value=_make_plan_row())
        client = _create_client(repo)
        client.app.state.plan_executor = None
        response = client.post("/api/execution-plans/bracket-1/cancel", json=_cancel_bracket_body())
        assert response.status_code == 503
        client.close()

    def test_cancel_concurrent_status_change_409(self) -> None:
        """Given concurrent status change, Then 409."""
        repo = AsyncMock()
        repo.get_execution_plan = AsyncMock(return_value=_make_plan_row(status="armed"))
        repo.update_execution_plan_status = AsyncMock(return_value=None)
        client = _create_client(repo)
        response = client.post("/api/execution-plans/bracket-1/cancel", json=_cancel_bracket_body())
        assert response.status_code == 409
        client.close()

    def test_cancel_with_children_concurrent_status_change_409(self) -> None:
        """409 path inside the caps-guarded cancel branch (with active children).

        Given: a bracket plan whose executor reports at least one
            active child and whose ``update_execution_plan_status``
            returns ``None`` inside the caps guard,
        When: cancel is invoked,
        Then: the route raises HTTP 409 from inside the caps guard
            context — covers the refactored concurrent-change branch.
        """
        repo = AsyncMock()
        plan = _make_plan_row(status="active")
        plan["params"]["child_client_order_ids"] = ["cid-1"]
        repo.get_execution_plan = AsyncMock(return_value=plan)
        repo.update_execution_plan_status = AsyncMock(return_value=None)
        repo.get_exchange_order_id_for_client_order_id = AsyncMock(return_value=None)
        client = _create_client(repo)
        client.app.state.plan_executor._extract_child_ids = MagicMock(return_value=["cid-1"])
        response = client.post("/api/execution-plans/bracket-1/cancel", json=_cancel_bracket_body())
        assert response.status_code == 409
        client.close()

    def test_cancel_command_insert_failure_500(self) -> None:
        """Given cancel command insert fails, Then 500 + plan compensated to failed."""
        repo = AsyncMock()
        plan = _make_plan_row(status="active")
        plan["params"]["child_client_order_ids"] = ["cid-1"]
        repo.get_execution_plan = AsyncMock(return_value=plan)
        repo.update_execution_plan_status = AsyncMock(return_value=1)
        repo.get_exchange_order_id_for_client_order_id = AsyncMock(return_value=None)
        repo.insert_trade_command = AsyncMock(side_effect=RuntimeError("DB"))
        client = _create_client(repo)
        client.app.state.plan_executor._extract_child_ids = MagicMock(return_value=["cid-1"])
        response = client.post("/api/execution-plans/bracket-1/cancel", json=_cancel_bracket_body())
        assert response.status_code == 500
        client.close()

    def test_cancel_plan_not_found_after_update_500(self) -> None:
        """Given plan update succeeds but re-read returns None, Then 500."""
        repo = AsyncMock()
        repo.get_execution_plan = AsyncMock(side_effect=[_make_plan_row(status="armed"), None])
        repo.update_execution_plan_status = AsyncMock(return_value=1)
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")
        client = _create_client(repo)
        response = client.post("/api/execution-plans/bracket-1/cancel", json=_cancel_bracket_body())
        assert response.status_code == 500
        client.close()

    def test_cancel_active_bracket_without_native_instrument_skips_cancel_insert(self) -> None:
        """Given active bracket without native_instrument, Then cancel emits nothing and still succeeds."""
        repo = AsyncMock()
        plan = _make_plan_row(status="active")
        plan["params"] = {"child_client_order_ids": ["cid-1"]}
        repo.get_execution_plan = AsyncMock(return_value=plan)
        repo.update_execution_plan_status = AsyncMock(return_value=1)
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")
        client = _create_client(repo)
        client.app.state.plan_executor._extract_child_ids = MagicMock(return_value=["cid-1"])

        response = client.post("/api/execution-plans/bracket-1/cancel", json=_cancel_bracket_body())

        assert response.status_code == 200
        repo.insert_trade_command.assert_not_called()
        client.close()

    def test_cancel_active_bracket_venue_lookup_error_is_logged_and_cancel_continues(self) -> None:
        """Given venue lookup failure, Then cancel command is still emitted."""
        repo = AsyncMock()
        plan = _make_plan_row(status="active")
        plan["params"]["child_client_order_ids"] = ["cid-1"]
        repo.get_execution_plan = AsyncMock(return_value=plan)
        repo.update_execution_plan_status = AsyncMock(return_value=1)
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")
        repo.get_exchange_order_id_for_client_order_id = AsyncMock(
            side_effect=RuntimeError("lookup failed")
        )
        repo.insert_trade_command = AsyncMock(return_value=(1, "cmd-1"))
        client = _create_client(repo)
        client.app.state.plan_executor._extract_child_ids = MagicMock(return_value=["cid-1"])

        response = client.post("/api/execution-plans/bracket-1/cancel", json=_cancel_bracket_body())

        assert response.status_code == 200
        repo.insert_trade_command.assert_awaited_once()
        client.close()

    def test_cancel_command_insert_failure_with_failed_compensation_still_returns_500(self) -> None:
        """Given cancel insert and failed-compensation both fail, Then route still returns 500."""
        repo = AsyncMock()
        plan = _make_plan_row(status="active")
        plan["params"]["child_client_order_ids"] = ["cid-1"]
        repo.get_execution_plan = AsyncMock(return_value=plan)
        repo.update_execution_plan_status = AsyncMock(side_effect=[1, RuntimeError("comp failed")])
        repo.get_exchange_order_id_for_client_order_id = AsyncMock(return_value=None)
        repo.insert_trade_command = AsyncMock(side_effect=RuntimeError("DB"))
        client = _create_client(repo)
        client.app.state.plan_executor._extract_child_ids = MagicMock(return_value=["cid-1"])

        response = client.post("/api/execution-plans/bracket-1/cancel", json=_cancel_bracket_body())

        assert response.status_code == 500
        client.close()


class TestResolveAveragePrice:
    """Tests for _resolve_average_price helper."""

    def test_returns_none_when_no_position_matches_cycle(self) -> None:
        """Given no matching position row, Then None is returned."""
        cycle = _make_cycle_row()
        positions = [
            {
                "public_id": "pos-2",
                "exchange": "kraken_futures",
                "instrument": "ETH-USD",
                "instrument_public_id": "inst-eth",
                "mode": "paper",
                "wallet_public_id": "wallet-1",
                "average_price": 2000.0,
            }
        ]

        assert _resolve_average_price(positions, cycle) is None

    def test_returns_none_when_matching_position_average_price_is_not_positive(self) -> None:
        """Given matching row with non-positive average_price, Then None is returned."""
        cycle = _make_cycle_row()
        positions = [
            {
                "public_id": "pos-1",
                "exchange": "kraken_futures",
                "instrument": "BTC-USD",
                "instrument_public_id": "inst-1",
                "mode": "paper",
                "wallet_public_id": "wallet-1",
                "average_price": 0.0,
            }
        ]

        assert _resolve_average_price(positions, cycle) is None


class TestGetBracket:
    """Tests for GET /api/execution-plans/{id}."""

    def test_get_bracket_200(self) -> None:
        """Given existing bracket, Then 200 with plan data."""
        repo = AsyncMock()
        repo.get_execution_plan = AsyncMock(return_value=_make_plan_row())
        client = _create_client(repo)
        response = client.get("/api/execution-plans/bracket-1")
        assert response.status_code == 200
        assert response.json()["payload"]["plan_type"] == "bracket"
        client.close()

    def test_get_bracket_not_found_404(self) -> None:
        """Given nonexistent bracket, Then 404."""
        repo = AsyncMock()
        repo.get_execution_plan = AsyncMock(return_value=None)
        client = _create_client(repo)
        response = client.get("/api/execution-plans/nonexistent")
        assert response.status_code == 404
        client.close()


class TestListDecisions:
    """Tests for GET /api/execution-plans/{id}/decisions."""

    def test_list_decisions_200(self) -> None:
        """Given plan with decisions, Then 200 with list."""
        repo = AsyncMock()
        repo.get_execution_plan = AsyncMock(return_value=_make_plan_row())
        repo.list_execution_plan_decisions = AsyncMock(
            return_value=[
                {
                    "public_id": "dec-1",
                    "timestamp": _ts(),
                    "session_id": "sess-1",
                    "sequence_id": 0,
                    "plan_public_id": "bracket-1",
                    "decision_type": "bracket_created",
                    "decided_at": _ts(),
                    "trigger_type": "api",
                    "evidence": {},
                    "emitted_command_public_id": None,
                    "new_status": None,
                    "reason": "test",
                    "decision_importance": "action",
                    "source_surface": "api",
                }
            ]
        )
        client = _create_client(repo)
        response = client.get("/api/execution-plans/bracket-1/decisions")
        assert response.status_code == 200
        assert response.json()["count"] == 1
        client.close()

    def test_list_decisions_not_found_404(self) -> None:
        """Given nonexistent plan, Then 404."""
        repo = AsyncMock()
        repo.get_execution_plan = AsyncMock(return_value=None)
        client = _create_client(repo)
        response = client.get("/api/execution-plans/nonexistent/decisions")
        assert response.status_code == 404
        client.close()


class TestPlanSizingExchangeIntegrity:
    """Exchange and rename semantics of the fail-closed plan sizing."""

    def test_create_bracket_exchange_mismatch_fails_closed_422(self) -> None:
        """Given a position re-homed to another venue, Then 422.

        revise_instrument can keep the instrument public id while
        changing the exchange — a reduce-only command must never target
        the wrong venue.
        """
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=_make_cycle_row())
        repo.get_instrument_tick_route = AsyncMock(return_value=_paper_tick_route())
        repo.get_positions = AsyncMock(
            return_value=[
                {
                    "public_id": "pos-1",
                    "exchange": "binance",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "mode": "paper",
                    "wallet_public_id": "wallet-1",
                    "quantity": 1.0,
                    "average_price": 50000.0,
                    "position_cycle_public_id": "cycle-1",
                }
            ]
        )
        client = _create_client(repo)
        response = client.post("/api/execution-plans", json=_create_bracket_body())
        assert response.status_code == 422
        assert "exchange disagrees" in response.json()["detail"].lower()
        client.close()

    def test_create_bracket_null_entry_price_fails_closed_422(self) -> None:
        """Given a matched position with an honest-NULL entry, Then 422.

        An opposing-shard aggregate has no truthful entry price, so
        SL/TP sanity cannot be validated — the bracket must refuse
        instead of silently skipping the wrong-side guards.
        """
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=_make_cycle_row())
        repo.get_instrument_tick_route = AsyncMock(return_value=_paper_tick_route())
        repo.get_positions = AsyncMock(
            return_value=[
                {
                    "public_id": "pos-1",
                    "exchange": "paper",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "mode": "paper",
                    "wallet_public_id": "wallet-1",
                    "quantity": 1.0,
                    "average_price": None,
                    "position_cycle_public_id": "cycle-1",
                }
            ]
        )
        client = _create_client(repo)
        response = client.post("/api/execution-plans", json=_create_bracket_body())
        assert response.status_code == 422
        assert "entry price" in response.json()["detail"].lower()
        client.close()

    def test_create_bracket_symbol_rename_uses_current_native_symbol(self) -> None:
        """Given a renamed symbol on the same identity, Then 200.

        Identity matching survives the rename and the plan freezes the
        position's CURRENT native symbol, not the shard-key spelling.
        """
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=_make_cycle_row())
        repo.get_instrument_tick_route = AsyncMock(
            return_value=_paper_tick_route(native_symbol="XBT-USD")
        )
        repo.get_positions = AsyncMock(
            return_value=[
                {
                    "public_id": "pos-1",
                    "exchange": "paper",
                    "instrument": "XBT-USD",
                    "instrument_public_id": "inst-1",
                    "mode": "paper",
                    "wallet_public_id": "wallet-1",
                    "quantity": 1.0,
                    "average_price": 50000.0,
                    "position_cycle_public_id": "cycle-1",
                }
            ]
        )
        repo.insert_execution_plan = AsyncMock(return_value=(1, "bracket-1"))
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")
        repo.get_execution_plan = AsyncMock(return_value=_make_plan_row())
        client = _create_client(repo)
        response = client.post("/api/execution-plans", json=_create_bracket_body())
        assert response.status_code == 200
        inserted = repo.insert_execution_plan.await_args.args[0]
        assert inserted["params"]["native_instrument"] == "XBT-USD"
        assert inserted["params"]["source_exchange"] == "kraken"
        client.close()


def _read_granted_principal() -> AuthPrincipal:
    """Return an OPERATOR whose ONLY wallet visibility is a personal read grant."""
    return AuthPrincipal(
        username="carol",
        role=UserRole.OPERATOR,
        user_public_id="user-carol",
        operator_public_ids=[],
    )


def _read_granted_repo(operator_public_id: str | None = "op-foreign") -> AsyncMock:
    """Return a repo where wallet-1 is read-granted but operator-covered by nobody.

    The plan carries a FOREIGN ``operator_public_id`` by default — an
    operator the read-granted caller has no membership in — because that is
    the shape production rows have. A record-operator narrowing reintroduced
    on any read path 403s on it before the wallet is ever consulted, so the
    read tests only prove anything with a non-``None`` operator here.

    Args:
        operator_public_id: Operator stamped on the plan row; pass ``None``
            for the operator-less shape that reaches the wallet gate.

    Returns:
        Repository double whose only visibility of wallet-1 is a read grant.
    """
    repo = AsyncMock()
    repo.get_execution_plan = AsyncMock(
        return_value=_make_plan_row(operator_public_id=operator_public_id)
    )
    repo.list_accessible_wallets_for_operators = AsyncMock(return_value=[])
    repo.list_readable_wallets_for_user = AsyncMock(return_value=[{"public_id": "wallet-1"}])
    repo.list_execution_plan_decisions = AsyncMock(return_value=[])
    return repo


class TestReadGrantPlaneSeparation:
    """A zero-membership read grant opens reads and stays shut on trades.

    The single most important property of the read/trade split: the same
    principal, the same plan, and the same wallet must answer 200 on the
    GET surfaces and 403 on the POST cancel surface. These tests fail if
    the read primitive ever inherits the trade plane's empty-operator
    short-circuit, and they fail if the trade primitive ever starts
    consulting the read-grant union.
    """

    def test_read_grant_opens_plan_detail(self) -> None:
        """GET detail resolves through the read plane.

        Given: an OPERATOR with ZERO operator memberships whose only
            visibility of wallet-1 is a personal read grant, and a plan
            owned by a FOREIGN operator,
        When: the plan detail endpoint is requested,
        Then: the plan is returned, and the read-plane lookup was asked
            with the caller's user id and the EMPTY operator list — proving
            the record's operator was not passed as a narrowing parameter.
        """
        repo = _read_granted_repo()
        client = _create_client(repo, principal=_read_granted_principal())
        response = client.get("/api/execution-plans/bracket-1")
        assert response.status_code == 200
        assert response.json()["payload"]["public_id"] == "bracket-1"
        call = repo.list_readable_wallets_for_user.await_args
        assert call.args[0] == "user-carol"
        assert call.args[1] == []
        repo.list_accessible_wallets_for_operators.assert_not_awaited()
        client.close()

    def test_read_grant_opens_plan_decisions(self) -> None:
        """GET decisions resolves through the read plane.

        Given: the same read-granted, membership-less caller and the same
            foreign-operator plan,
        When: the plan decisions endpoint is requested,
        Then: the audit rows are returned rather than a 403.
        """
        repo = _read_granted_repo()
        client = _create_client(repo, principal=_read_granted_principal())
        response = client.get("/api/execution-plans/bracket-1/decisions")
        assert response.status_code == 200
        assert response.json()["count"] == 0
        repo.list_accessible_wallets_for_operators.assert_not_awaited()
        client.close()

    def test_read_grant_is_refused_on_cancel(self) -> None:
        """POST cancel resolves through the trade plane and refuses.

        Given: the same read-granted, membership-less caller and the same
            foreign-operator plan they can successfully GET,
        When: the cancel endpoint is posted to,
        Then: HTTP 403 is returned by the trade-plane operator check, and
            the read-grant union was never consulted.
        """
        repo = _read_granted_repo()
        client = _create_client(repo, principal=_read_granted_principal())
        response = client.post("/api/execution-plans/bracket-1/cancel", json=_cancel_bracket_body())
        assert response.status_code == 403
        assert response.json()["detail"] == "Operator not in accessible set"
        repo.list_readable_wallets_for_user.assert_not_awaited()
        repo.update_execution_plan_status.assert_not_awaited()
        client.close()

    def test_read_grant_is_refused_on_cancel_of_operatorless_plan(self) -> None:
        """The trade-plane WALLET gate refuses too, not just the operator gate.

        Given: the same caller and an operator-less plan, so the trade
            resolver reaches its wallet check instead of stopping at the
            operator check,
        When: the cancel endpoint is posted to,
        Then: HTTP 403 comes from the wallet gate, which consulted the
            operator-only lookup and never the read-grant union.
        """
        repo = _read_granted_repo(operator_public_id=None)
        client = _create_client(repo, principal=_read_granted_principal())
        response = client.post("/api/execution-plans/bracket-1/cancel", json=_cancel_bracket_body())
        assert response.status_code == 403
        assert response.json()["detail"] == "Wallet not in accessible set"
        repo.list_accessible_wallets_for_operators.assert_awaited()
        repo.list_readable_wallets_for_user.assert_not_awaited()
        repo.update_execution_plan_status.assert_not_awaited()
        client.close()


class TestCreateBracketCurrentPriceValidation:
    """Reject already-triggered bracket thresholds against current market price."""

    @staticmethod
    def _setup_repo(
        *,
        direction: str = "long",
        quantity: float = 1.0,
        mark_price: float | None = None,
        candle: dict[str, object] | None = None,
    ) -> AsyncMock:
        """Build a repo stub with configurable mark or latest candle price."""
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(
            return_value=_make_cycle_row(direction=direction)
        )
        repo.get_instrument_tick_route = AsyncMock(return_value=_paper_tick_route())
        repo.get_instrument_capabilities = AsyncMock(return_value=[{"supports_reduce_only": True}])
        repo.get_positions = AsyncMock(
            return_value=[
                {
                    "public_id": "pos-1",
                    "exchange": "paper",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "mode": "paper",
                    "wallet_public_id": "wallet-1",
                    "quantity": quantity,
                    "average_price": 50000.0,
                    "mark_price": mark_price,
                    "marked_at": (
                        datetime.now(UTC) - timedelta(seconds=10)
                        if mark_price is not None
                        else None
                    ),
                    "mark_stale": False,
                    "position_cycle_public_id": "cycle-1",
                }
            ]
        )
        repo.get_active_latest_1m_candle_price = AsyncMock(return_value=candle)
        repo.insert_execution_plan = AsyncMock(return_value=(1, "bracket-1"))
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")
        repo.get_execution_plan = AsyncMock(return_value=_make_plan_row())
        return repo

    @pytest.mark.parametrize(
        "case",
        [
            ("long", 1.0, 48000.0, 49000.0, None, 422),
            ("long", 1.0, 48000.0, 48000.0, None, 422),
            ("long", 1.0, 48000.0, 47000.0, None, 200),
            ("long", 1.0, 55000.0, None, 53000.0, 422),
            ("long", 1.0, 55000.0, None, 56000.0, 200),
            ("short", -1.0, 52000.0, 51000.0, None, 422),
            ("short", -1.0, 52000.0, 53000.0, None, 200),
            ("short", -1.0, 46000.0, None, 48000.0, 422),
            ("short", -1.0, 46000.0, None, 45000.0, 200),
        ],
    )
    def test_create_bracket_validates_thresholds_against_current_mark(
        self,
        case: tuple[str, float, float, float | None, float | None, int],
    ) -> None:
        """Refuse SL/TP levels that would fire immediately at current market price.

        Given: An open position with average entry 50000 and a fresh current mark.
        When: Creating a bracket whose SL/TP is valid against entry price but
            already breached (or safe) against the current mark.
        Then: Already-triggered brackets return 422; un-triggered ones return 200.
        """
        direction, quantity, mark_price, sl_price, tp_price, expected_status = case
        repo = self._setup_repo(direction=direction, quantity=quantity, mark_price=mark_price)
        client = _create_client(repo)
        response = client.post(
            "/api/execution-plans",
            json=_create_bracket_body(sl_price=sl_price, tp_price=tp_price),
        )
        assert response.status_code == expected_status
        client.close()

    def test_create_bracket_uses_fresh_candle_fallback_and_ignores_stale_candle(self) -> None:
        """Fall back to a fresh 1m candle when mark_price is absent/stale, ignoring stale candles.

        Given: A long position with stale ``mark_price`` and either a fresh 48000
            1m candle or a 10-minute-old stale candle.
        When: Creating a bracket with ``sl_price=49000``.
        Then: The fresh candle rejects the already-triggered SL with 422, while
            the stale candle is ignored and creation returns 200.
        """
        now = datetime.now(UTC)
        fresh_repo = self._setup_repo(
            mark_price=50000.0,
            candle={"close": 48000.0, "open_at": now - timedelta(seconds=30)},
        )
        fresh_repo.get_positions.return_value[0]["mark_stale"] = True
        client = _create_client(fresh_repo)
        assert (
            client.post(
                "/api/execution-plans",
                json=_create_bracket_body(sl_price=49000.0, tp_price=None),
            ).status_code
            == 422
        )
        client.close()

        stale_repo = self._setup_repo(
            mark_price=None,
            candle={"close": 48000.0, "open_at": now - timedelta(minutes=10)},
        )
        client_stale = _create_client(stale_repo)
        assert (
            client_stale.post(
                "/api/execution-plans",
                json=_create_bracket_body(sl_price=49000.0, tp_price=None),
            ).status_code
            == 200
        )
        client_stale.close()

    def test_create_bracket_requires_recent_marked_at_and_prefers_newer_evidence(self) -> None:
        """Ignore unknown-age or stale marks and prefer the newer of mark and candle.

        Given: A long position with entry 50000 and combinations of unknown-age
            marks (``marked_at=None``), stale marks (>60s), and fresh marks paired
            with newer or older 1m candles.
        When: Creating a bracket with ``sl_price=49000``.
        Then: Unknown-age or >60s marks never refuse the stop; when both mark and
            candle are within 60s, the newer timestamp governs.
        """
        now = datetime.now(UTC)

        unknown_age_repo = self._setup_repo(mark_price=48000.0, candle=None)
        unknown_age_repo.get_positions.return_value[0]["marked_at"] = None
        client_unknown = _create_client(unknown_age_repo)
        assert (
            client_unknown.post(
                "/api/execution-plans",
                json=_create_bracket_body(sl_price=49000.0, tp_price=None),
            ).status_code
            == 200
        )
        client_unknown.close()

        aged_mark_repo = self._setup_repo(mark_price=48000.0, candle=None)
        aged_mark_repo.get_positions.return_value[0]["marked_at"] = now - timedelta(seconds=90)
        client_aged = _create_client(aged_mark_repo)
        assert (
            client_aged.post(
                "/api/execution-plans",
                json=_create_bracket_body(sl_price=49000.0, tp_price=None),
            ).status_code
            == 200
        )
        client_aged.close()

        newer_candle_repo = self._setup_repo(
            mark_price=48000.0,
            candle={"close": 50000.0, "open_at": now - timedelta(seconds=20)},
        )
        newer_candle_repo.get_positions.return_value[0]["marked_at"] = now - timedelta(seconds=45)
        client_newer_candle = _create_client(newer_candle_repo)
        assert (
            client_newer_candle.post(
                "/api/execution-plans",
                json=_create_bracket_body(sl_price=49000.0, tp_price=None),
            ).status_code
            == 200
        )
        client_newer_candle.close()

        newer_mark_repo = self._setup_repo(
            mark_price=48000.0,
            candle={"close": 50000.0, "open_at": now - timedelta(seconds=100)},
        )
        newer_mark_repo.get_positions.return_value[0]["marked_at"] = now - timedelta(seconds=5)
        client_newer_mark = _create_client(newer_mark_repo)
        assert (
            client_newer_mark.post(
                "/api/execution-plans",
                json=_create_bracket_body(sl_price=49000.0, tp_price=None),
            ).status_code
            == 422
        )
        client_newer_mark.close()

    def test_create_bracket_ignores_candle_lookup_db_error(self) -> None:
        """Database errors in the 1m candle lookup never break stop creation.

        Given: A repo whose ``get_active_latest_1m_candle_price`` raises
            ``RuntimeError``.
        When: Creating a bracket with no fresh mark (and separately with a fresh
            breached mark).
        Then: With no fresh mark the stop is armed (200); with a fresh breached
            mark the mark still refuses the already-triggered stop (422).
        """
        no_mark_repo = self._setup_repo(mark_price=None, candle=None)
        no_mark_repo.get_active_latest_1m_candle_price = AsyncMock(
            side_effect=RuntimeError("db down")
        )
        client_no_mark = _create_client(no_mark_repo)
        assert (
            client_no_mark.post(
                "/api/execution-plans",
                json=_create_bracket_body(sl_price=49000.0, tp_price=None),
            ).status_code
            == 200
        )
        client_no_mark.close()

        mark_repo = self._setup_repo(mark_price=48000.0, candle=None)
        mark_repo.get_active_latest_1m_candle_price = AsyncMock(side_effect=RuntimeError("db down"))
        client_mark = _create_client(mark_repo)
        assert (
            client_mark.post(
                "/api/execution-plans",
                json=_create_bracket_body(sl_price=49000.0, tp_price=None),
            ).status_code
            == 422
        )
        client_mark.close()

    def test_current_price_helpers_reject_missing_invalid_and_non_mapping_values(self) -> None:
        """Current-price helpers reject missing, unknown-age, naive, stale, and invalid inputs.

        Given: Missing/stale/boolean/non-positive/unknown-age position marks and
            malformed or stale 1m candle projections.
        When: ``_is_recent_evidence``, ``_fresh_position_mark``, and
            ``_fresh_candle_close`` parse them.
        Then: Each invalid or stale input yields ``False`` or ``None``.
        """
        now = datetime.now(UTC)
        assert not _is_recent_evidence(None, now)
        assert not _is_recent_evidence(datetime(2026, 12, 25, 0, 0, 0), now)
        assert not _is_recent_evidence(now + timedelta(seconds=5), now)
        assert not _is_recent_evidence(now - timedelta(seconds=61), now)
        assert _is_recent_evidence(now - timedelta(seconds=30), now)
        assert _fresh_position_mark(None, now) is None
        assert (
            _fresh_position_mark(
                cast(Any, {"mark_price": True, "marked_at": now, "mark_stale": False}),
                now,
            )
            is None
        )
        assert (
            _fresh_position_mark(
                cast(Any, {"mark_price": 0.0, "marked_at": now, "mark_stale": False}),
                now,
            )
            is None
        )
        assert (
            _fresh_position_mark(
                cast(Any, {"mark_price": 100.0, "marked_at": None, "mark_stale": False}),
                now,
            )
            is None
        )
        assert _fresh_candle_close(None, now) is None
        assert _fresh_candle_close({"close": True, "open_at": now}, now) is None
        assert _fresh_candle_close({"close": 100.0, "open_at": "bad"}, now) is None
        assert _fresh_candle_close({"close": -1.0, "open_at": now}, now) is None
        assert (
            _fresh_candle_close(
                {"close": 100.0, "open_at": now - timedelta(seconds=150)},
                now,
            )
            is None
        )

    @pytest.mark.asyncio
    async def test_live_stop_cap_warning_reports_missing_and_exceeded_caps(self) -> None:
        """Upfront live-stop cap warnings flag missing caps and exceeded per-instrument or scalar limits.

        Given: A paper cycle, plus live cycles with missing caps, exceeded dict cap,
            exceeded scalar cap, compatible cap, boolean cap, and malformed cap,
        When: live_stop_cap_warning evaluates each case,
        Then: Paper, compatible, bool, and malformed caps return None, while missing
            and exceeded live caps return clear warning strings.
        """
        principal = AuthPrincipal(
            user_public_id="user-1",
            username="alice",
            role=UserRole.ADMIN,
        )
        paper_cycle = _make_cycle_row()
        live_cycle = {**paper_cycle, "mode": "live"}
        repo = AsyncMock()
        assert (
            await live_stop_cap_warning(
                repo=repo, principal=principal, cycle=paper_cycle, total_quantity=10.0
            )
            is None
        )
        repo.get_user_trading_caps.assert_not_awaited()

        repo.get_user_trading_caps = AsyncMock(return_value=None)
        missing = await live_stop_cap_warning(
            repo=repo, principal=principal, cycle=live_cycle, total_quantity=1.0
        )
        assert missing is not None and "live_caps_row_required" in missing

        repo.get_user_trading_caps = AsyncMock(
            return_value={"max_order_quantity_per_instrument": {"inst-1": 0.5}}
        )
        exceeded = await live_stop_cap_warning(
            repo=repo, principal=principal, cycle=live_cycle, total_quantity=1.0
        )
        assert exceeded is not None and "max_order_quantity_per_instrument" in exceeded

        repo.get_user_trading_caps = AsyncMock(
            return_value={"max_order_quantity_per_instrument": 0.5}
        )
        scalar_exceeded = await live_stop_cap_warning(
            repo=repo, principal=principal, cycle=live_cycle, total_quantity=1.0
        )
        assert scalar_exceeded is not None and "0.5" in scalar_exceeded

        for value in (2.0, None, True, "bad", {"other-inst": 0.1}):
            repo.get_user_trading_caps = AsyncMock(
                return_value={"max_order_quantity_per_instrument": value}
            )
            assert (
                await live_stop_cap_warning(
                    repo=repo, principal=principal, cycle=live_cycle, total_quantity=1.0
                )
                is None
            )

    def test_create_live_bracket_records_cap_warning_without_blocking(self) -> None:
        """Creating a live bracket with missing caps still returns 200 and records cap_warning.

        Given: A live cycle whose creator has no UserTradingCaps row,
        When: POST /api/execution-plans creates a bracket,
        Then: HTTP 200 is returned with cap_warning in both plan params and decision evidence.
        """
        repo = AsyncMock()
        live_cycle = {**_make_cycle_row(), "mode": "live", "exchange": "kraken"}
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=live_cycle)
        repo.get_instrument_tick_route = AsyncMock(
            return_value=_paper_tick_route(
                exchange="kraken",
                source_exchange=None,
                source_instrument_public_id=None,
            )
        )
        repo.get_user_trading_caps = AsyncMock(return_value=None)
        repo.get_positions = AsyncMock(
            return_value=[
                {
                    "public_id": "pos-1",
                    "exchange": "kraken",
                    "instrument": "BTC-USD",
                    "instrument_public_id": "inst-1",
                    "mode": "live",
                    "wallet_public_id": "wallet-1",
                    "quantity": 1.0,
                    "average_price": 50000.0,
                    "position_cycle_public_id": "cycle-1",
                }
            ]
        )
        repo.insert_execution_plan = AsyncMock(return_value=(1, "bracket-live-1"))
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")
        repo.get_execution_plan = AsyncMock(
            return_value={**_make_plan_row(), "mode": "live", "exchange": "kraken"}
        )
        client = _create_client(repo)
        response = client.post(
            "/api/execution-plans", json=_create_bracket_body(sl_price=49000.0, tp_price=None)
        )
        assert response.status_code == 200
        assert "cap_warning" in repo.insert_execution_plan.await_args.args[0]["params"]
        assert (
            "cap_warning" in repo.insert_execution_plan_decision.call_args.kwargs["row"]["evidence"]
        )
        client.close()
