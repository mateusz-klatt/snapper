"""Tests for trailing stop REST API endpoints."""

from collections.abc import AsyncGenerator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Any
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from snapper.application.plans.service import PlanExecutorService
from snapper.application.plans.trailing_stop import TrailingStopEvaluator
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.auth.dependencies import require_authentication
from snapper.auth.dependencies import validate_csrf_token
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.server.app import create_app
from snapper.server.app import get_repository_dependency
from snapper.server.dependencies import get_caps_enforcer_dependency
from snapper.server.trailing_stop_routes import _coerce_float_param


async def _noop_lifespan(_app: FastAPI) -> AsyncGenerator[None]:
    """Disable application lifespan for endpoint-only tests."""
    yield


def _ts() -> datetime:
    return datetime(2026, 4, 13, tzinfo=UTC)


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
    operator_public_id: str | None = None,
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
        "operator_public_id": operator_public_id,
        "direction": "long",
        "max_qty": 1.0,
        "status": status,
        "opened_at": now,
        "closed_at": None,
        "opening_command_public_id": None,
        "closing_command_public_id": None,
    }


def _make_plan_row(
    public_id: str = "ts-1",
    status: str = "armed",
    operator_public_id: str | None = None,
) -> dict[str, Any]:
    now = _ts()
    return {
        "public_id": public_id,
        "timestamp": now,
        "session_id": "s1",
        "sequence_id": 1,
        "plan_type": "trailing_stop",
        "created_by_user_id": "test",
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
            "trailing_pct": 5.0,
            "min_lock_pct": 0.0,
            "entry_price": 50000.0,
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


def _create_body(
    trailing_pct: float = 5.0,
    min_lock_pct: float = 0.0,
) -> dict[str, Any]:
    return {
        "type": "create_trailing_stop_command",
        "session_id": "s1",
        "sequence_id": 1,
        "public_id": "req-1",
        "timestamp": _ts().isoformat(),
        "payload": {
            "position_cycle_public_id": "cycle-1",
            "trailing_pct": trailing_pct,
            "min_lock_pct": min_lock_pct,
        },
    }


def _cancel_body() -> dict[str, Any]:
    return {
        "type": "cancel_trailing_stop_command",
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
    mock_executor.plans = {}
    mock_executor.evaluators = {}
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


class TestCoerceFloatParam:
    """Unit tests for trailing-stop JSON param coercion."""

    def test_returns_zero_for_non_scalar_json_value(self) -> None:
        """Given a non-scalar JSON value, Then coercion falls back to 0.0."""
        params: dict[str, Any] = {"trailing_pct": {"unexpected": "shape"}}
        assert _coerce_float_param(params, "trailing_pct") == 0.0


class TestCreateTrailingStop:
    """Tests for POST /api/trailing-stops."""

    def test_create_success(self) -> None:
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
        repo.insert_execution_plan = AsyncMock(return_value=(1, "ts-1"))
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")
        repo.get_execution_plan = AsyncMock(return_value=_make_plan_row())
        client = _create_client(repo)
        response = client.post("/api/trailing-stops", json=_create_body())
        assert response.status_code == 200
        data = response.json()
        assert data["payload"]["plan_type"] == "trailing_stop"
        assert data["payload"]["status"] == "armed"
        inserted_row = repo.insert_execution_plan.await_args.args[0]
        assert inserted_row["exchange"] == "paper"
        assert inserted_row["mode"] == "paper"
        assert inserted_row["params"]["source_exchange"] == "kraken"
        reg_kwargs = client.app.state.plan_executor._register_plan.call_args.kwargs
        assert reg_kwargs["tick_route"].route_key == "kraken:BTC-USD"
        assert reg_kwargs["tick_route"].execution_exchange == "paper"

    def test_create_live_success_omits_source_exchange_param(self) -> None:
        """Live cycle creates trailing stop without a paper source_exchange param.

        Given: an open live walutomat cycle whose DB route has source_exchange=None,
        When: POST /api/trailing-stops runs,
        Then: HTTP 200 arms the plan on walutomat:BTC-USD without source_exchange in params.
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
        repo.insert_execution_plan = AsyncMock(return_value=(1, "ts-live"))
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")
        live_plan = _make_plan_row(public_id="ts-live")
        live_plan["exchange"] = "walutomat"
        live_plan["mode"] = "live"
        repo.get_execution_plan = AsyncMock(return_value=live_plan)
        client = _create_client(repo)
        response = client.post("/api/trailing-stops", json=_create_body())
        assert response.status_code == 200
        inserted = repo.insert_execution_plan.await_args.args[0]
        assert "source_exchange" not in inserted["params"]
        reg_kwargs = client.app.state.plan_executor._register_plan.call_args.kwargs
        assert reg_kwargs["tick_route"].route_key == "walutomat:BTC-USD"
        client.close()

    def test_create_closed_cycle_returns_409(self) -> None:
        """Given closed cycle, Then 409."""
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(
            return_value=_make_cycle_row(status="closed")
        )
        client = _create_client(repo)
        response = client.post("/api/trailing-stops", json=_create_body())
        assert response.status_code == 409

    def test_create_invalid_trailing_pct_returns_422(self) -> None:
        """Given trailing_pct=0, Then 422 validation error."""
        repo = AsyncMock()
        client = _create_client(repo)
        response = client.post("/api/trailing-stops", json=_create_body(trailing_pct=0))
        assert response.status_code == 422

    def test_create_no_position_returns_422(self) -> None:
        """Given no open position for cycle, Then 422."""
        repo = AsyncMock()
        repo.get_instrument_tick_route = AsyncMock(return_value=_paper_tick_route())
        repo.get_instrument_capabilities = AsyncMock(return_value=[{"supports_reduce_only": True}])
        repo.get_positions = AsyncMock(return_value=[])
        cycle = _make_cycle_row()
        cycle["max_qty"] = 0.0
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=cycle)
        client = _create_client(repo)
        response = client.post("/api/trailing-stops", json=_create_body())
        assert response.status_code == 422

    def test_create_duplicate_returns_409(self) -> None:
        """Given unique constraint violation, Then 409."""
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
        repo.insert_execution_plan = AsyncMock(side_effect=Exception("UNIQUE constraint failed"))
        client = _create_client(repo)
        response = client.post("/api/trailing-stops", json=_create_body())
        assert response.status_code == 409

    def test_create_generic_insert_failure_returns_500(self) -> None:
        """Given non-unique insert failure, Then 500."""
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
        repo.insert_execution_plan = AsyncMock(side_effect=RuntimeError("connection lost"))
        client = _create_client(repo)
        response = client.post("/api/trailing-stops", json=_create_body())
        assert response.status_code == 500

    def test_create_no_average_price_returns_422(self) -> None:
        """Given position without average_price, Then 422."""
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
                    "average_price": None,
                    "position_cycle_public_id": "cycle-1",
                }
            ]
        )
        client = _create_client(repo)
        response = client.post("/api/trailing-stops", json=_create_body())
        assert response.status_code == 422
        assert "entry price" in response.json()["detail"].lower()

    def test_create_plan_not_found_after_insert(self) -> None:
        """Given plan inserted but not readable, Then 500."""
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
        repo.insert_execution_plan = AsyncMock(return_value=(1, "ts-1"))
        repo.get_execution_plan = AsyncMock(return_value=None)
        client = _create_client(repo)
        response = client.post("/api/trailing-stops", json=_create_body())
        assert response.status_code == 500

    def test_create_decision_failure_does_not_fail_request(self) -> None:
        """Given decision insert fails, Then 200 still returned (logged only)."""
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
        repo.insert_execution_plan = AsyncMock(return_value=(1, "ts-1"))
        repo.insert_execution_plan_decision = AsyncMock(side_effect=RuntimeError("DB down"))
        repo.get_execution_plan = AsyncMock(return_value=_make_plan_row())
        client = _create_client(repo)
        response = client.post("/api/trailing-stops", json=_create_body())
        assert response.status_code == 200

    def test_create_skips_non_matching_positions(self) -> None:
        """Given positions for different instruments, Then correct one used."""
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=_make_cycle_row())
        repo.get_instrument_tick_route = AsyncMock(return_value=_paper_tick_route())
        repo.get_instrument_capabilities = AsyncMock(return_value=[{"supports_reduce_only": True}])
        repo.get_positions = AsyncMock(
            return_value=[
                {
                    "public_id": "pos-2",
                    "exchange": "paper",
                    "instrument": "ETH-USD",
                    "instrument_public_id": "inst-eth",
                    "mode": "paper",
                    "wallet_public_id": "wallet-1",
                    "quantity": 2.0,
                    "average_price": 3000.0,
                    "position_cycle_public_id": None,
                },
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
                },
            ]
        )
        repo.insert_execution_plan = AsyncMock(return_value=(1, "ts-1"))
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")
        repo.get_execution_plan = AsyncMock(return_value=_make_plan_row())
        client = _create_client(repo)
        response = client.post("/api/trailing-stops", json=_create_body())
        assert response.status_code == 200

    def test_create_missing_capability_returns_422(self) -> None:
        """Given venue missing reduce_only, Then 422."""
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=_make_cycle_row())
        repo.get_instrument_tick_route = AsyncMock(return_value=_paper_tick_route())
        client = _create_client(repo)

        app = client.app
        executor = app.state.plan_executor
        executor._check_capabilities = AsyncMock(return_value=["supports_reduce_only"])

        response = client.post("/api/trailing-stops", json=_create_body())
        assert response.status_code == 422
        assert "capabilities" in response.json()["detail"].lower()

    def test_create_kraken_cash_refused_422_even_with_cap_row(self) -> None:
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
            response = client.post("/api/trailing-stops", json=_create_body())
        assert response.status_code == 422
        assert "supports_reduce_only" in response.json()["detail"]
        client.close()

    def test_create_inconsistent_mode_venue_refused_422(self) -> None:
        """Inconsistent (mode, exchange) is rejected before arming.

        Given: cycles with kraken_futures+paper and paper+live,
        When: POST /api/trailing-stops runs,
        Then: HTTP 422 with error_code=inconsistent_mode_venue and no insert occurs.
        """
        for exchange, mode in (("kraken_futures", "paper"), ("paper", "live")):
            repo = AsyncMock()
            repo.get_position_cycle_by_public_id = AsyncMock(
                return_value=_make_cycle_row(exchange=exchange, mode=mode)
            )
            client = _create_client(repo)
            response = client.post("/api/trailing-stops", json=_create_body())
            assert response.status_code == 422
            assert response.json()["detail"]["error_code"] == "inconsistent_mode_venue"
            repo.insert_execution_plan.assert_not_awaited()
            client.close()

    def test_create_paper_missing_source_exchange_refused_422(self) -> None:
        """Paper cycle without authoritative source_exchange cannot arm.

        Given: a paper cycle whose Instrument has source_exchange=None,
        When: POST /api/trailing-stops runs,
        Then: HTTP 422 with error_code=paper_source_feed_unavailable and no plan inserted.
        """
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=_make_cycle_row())
        repo.get_instrument_tick_route = AsyncMock(
            return_value=_paper_tick_route(source_exchange=None, source_instrument_public_id=None)
        )
        client = _create_client(repo)
        response = client.post("/api/trailing-stops", json=_create_body())
        assert response.status_code == 422
        assert response.json()["detail"]["error_code"] == "paper_source_feed_unavailable"
        repo.insert_execution_plan.assert_not_awaited()
        client.close()

    def test_create_disabled_live_execution_products_refused_422(self) -> None:
        """Live trailing stop refuses disabled kraken_futures and Kraken tokenized assets.

        Given: live cycles on kraken_futures and a Kraken tokenized asset,
        When: POST /api/trailing-stops runs,
        Then: HTTP 422 refuses both up front so neither can appear protected.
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
        futures_resp = futures_client.post("/api/trailing-stops", json=_create_body())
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
            token_resp = token_client.post("/api/trailing-stops", json=_create_body())
        assert token_resp.status_code == 422
        assert token_resp.json()["detail"]["error_code"] == "tokenized_unit_accounting_unavailable"
        token_repo.insert_execution_plan.assert_not_awaited()
        token_client.close()

    def test_create_position_symbol_mismatch_refused_422(self) -> None:
        """Position native symbol disagreeing with authoritative DB symbol refuses with 422.

        Given: a paper cycle whose DB route resolves BTC-USD while position carries XBT-USD,
        When: POST /api/trailing-stops runs,
        Then: HTTP 422 with error_code=instrument_symbol_mismatch and no plan inserted.
        """
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=_make_cycle_row())
        repo.get_instrument_tick_route = AsyncMock(return_value=_paper_tick_route())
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
        client = _create_client(repo)
        response = client.post("/api/trailing-stops", json=_create_body())
        assert response.status_code == 422
        assert response.json()["detail"]["error_code"] == "instrument_symbol_mismatch"
        repo.insert_execution_plan.assert_not_awaited()
        client.close()

    def test_create_executor_unavailable_returns_503(self) -> None:
        """Given no plan executor, Then 503."""
        repo = AsyncMock()
        app = create_app()
        app.router.lifespan_context = _noop_lifespan
        app.state.rest_tracker = SequenceTracker()
        app.state.plan_executor = None

        def skip_csrf() -> None:
            return None

        def skip_auth() -> AuthPrincipal:
            return AuthPrincipal(username="test_user", role=UserRole.ADMIN)

        app.dependency_overrides[validate_csrf_token] = skip_csrf
        app.dependency_overrides[require_authentication] = skip_auth
        app.dependency_overrides[get_repository_dependency] = lambda: repo
        client = TestClient(app)
        response = client.post("/api/trailing-stops", json=_create_body())
        assert response.status_code == 503

    def test_create_with_min_lock_warning(self) -> None:
        """Given min_lock_pct > 0, Then decision evidence has warning."""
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
        repo.insert_execution_plan = AsyncMock(return_value=(1, "ts-1"))
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")
        repo.get_execution_plan = AsyncMock(return_value=_make_plan_row())
        client = _create_client(repo)
        response = client.post("/api/trailing-stops", json=_create_body(min_lock_pct=5.0))
        assert response.status_code == 200
        decision_call = repo.insert_execution_plan_decision.call_args
        evidence = decision_call.kwargs["row"]["evidence"]
        assert "warning" in evidence

    def test_create_live_trailing_stop_preserves_min_lock_and_cap_warning(self) -> None:
        """A live trailing stop with missing caps keeps warning and adds cap_warning.

        Given: A live cycle whose creator has no UserTradingCaps row and min_lock_pct > 0,
        When: POST /api/trailing-stops creates the trailing stop,
        Then: HTTP 200 returns and both warning and cap_warning are persisted.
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
        repo.get_instrument_capabilities = AsyncMock(return_value=[{"supports_reduce_only": True}])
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
        repo.insert_execution_plan = AsyncMock(return_value=(1, "ts-live-1"))
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")
        repo.get_execution_plan = AsyncMock(
            return_value={**_make_plan_row(), "mode": "live", "exchange": "kraken"}
        )
        client = _create_client(repo)
        response = client.post("/api/trailing-stops", json=_create_body(min_lock_pct=5.0))
        assert response.status_code == 200
        assert "cap_warning" in repo.insert_execution_plan.await_args.args[0]["params"]
        evidence = repo.insert_execution_plan_decision.call_args.kwargs["row"]["evidence"]
        assert "warning" in evidence
        assert "cap_warning" in evidence
        client.close()


class TestCancelTrailingStop:
    """Tests for POST /api/trailing-stops/{id}/cancel."""

    def test_cancel_armed_success(self) -> None:
        """Given armed trailing stop, When cancel, Then 200 with cancelled status."""
        repo = AsyncMock()
        plan = _make_plan_row(status="armed")
        repo.get_execution_plan = AsyncMock(return_value=plan)
        repo.update_execution_plan_status = AsyncMock(return_value=1)
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")

        cancelled_plan = dict(plan)
        cancelled_plan["status"] = "cancelled"
        repo.get_execution_plan = AsyncMock(side_effect=[plan, cancelled_plan])

        client = _create_client(repo)
        response = client.post("/api/trailing-stops/ts-1/cancel", json=_cancel_body())
        assert response.status_code == 200

    def test_cancel_not_found_returns_404(self) -> None:
        """Given nonexistent plan, Then 404."""
        repo = AsyncMock()
        repo.get_execution_plan = AsyncMock(return_value=None)
        client = _create_client(repo)
        response = client.post("/api/trailing-stops/nonexistent/cancel", json=_cancel_body())
        assert response.status_code == 404

    def test_cancel_active_with_children_emits_cancel_command(self) -> None:
        """Given active plan with child orders, Then cancel_requested + cancel command."""
        repo = AsyncMock()
        plan = _make_plan_row(status="active")
        plan["params"]["child_client_order_ids"] = ["child-1"]

        cancelled_plan = dict(plan)
        cancelled_plan["status"] = "cancel_requested"
        repo.get_execution_plan = AsyncMock(side_effect=[plan, cancelled_plan])
        repo.update_execution_plan_status = AsyncMock(return_value=1)
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")
        repo.get_exchange_order_id_for_client_order_id = AsyncMock(return_value="ex-ord-1")
        repo.insert_trade_command = AsyncMock(return_value=1)

        client = _create_client(repo)
        executor = client.app.state.plan_executor
        executor._extract_child_ids = MagicMock(return_value=["child-1"])

        response = client.post("/api/trailing-stops/ts-1/cancel", json=_cancel_body())
        assert response.status_code == 200
        repo.insert_trade_command.assert_called_once()
        cmd = repo.insert_trade_command.call_args.args[0]
        assert cmd["command_type"] == "cancel"

    def test_cancel_concurrent_status_change_returns_409(self) -> None:
        """Given concurrent status change, Then 409."""
        repo = AsyncMock()
        repo.get_execution_plan = AsyncMock(return_value=_make_plan_row(status="armed"))
        repo.update_execution_plan_status = AsyncMock(return_value=None)
        client = _create_client(repo)
        response = client.post("/api/trailing-stops/ts-1/cancel", json=_cancel_body())
        assert response.status_code == 409

    def test_cancel_with_children_concurrent_status_change_returns_409(self) -> None:
        """409 path inside the caps-guarded cancel branch (with active children).

        Given: a trailing-stop plan whose executor reports at least one
            active child and whose ``update_execution_plan_status``
            returns ``None`` inside the caps guard,
        When: cancel is invoked,
        Then: the route raises HTTP 409 from inside the caps guard
            context — covers the refactored concurrent-change branch.
        """
        repo = AsyncMock()
        plan = _make_plan_row(status="active")
        plan["params"]["child_client_order_ids"] = ["child-1"]
        repo.get_execution_plan = AsyncMock(return_value=plan)
        repo.update_execution_plan_status = AsyncMock(return_value=None)
        repo.get_exchange_order_id_for_client_order_id = AsyncMock(return_value="ex-1")

        client = _create_client(repo)
        executor = client.app.state.plan_executor
        executor._extract_child_ids = MagicMock(return_value=["child-1"])

        response = client.post("/api/trailing-stops/ts-1/cancel", json=_cancel_body())
        assert response.status_code == 409

    def test_cancel_child_command_insert_fails_returns_500(self) -> None:
        """Given cancel command insert failure, Then 500 + plan set to failed."""
        repo = AsyncMock()
        plan = _make_plan_row(status="active")
        plan["params"]["child_client_order_ids"] = ["child-1"]
        repo.get_execution_plan = AsyncMock(return_value=plan)
        repo.update_execution_plan_status = AsyncMock(return_value=1)
        repo.get_exchange_order_id_for_client_order_id = AsyncMock(return_value="ex-1")
        repo.insert_trade_command = AsyncMock(side_effect=RuntimeError("DB down"))

        client = _create_client(repo)
        executor = client.app.state.plan_executor
        executor._extract_child_ids = MagicMock(return_value=["child-1"])

        response = client.post("/api/trailing-stops/ts-1/cancel", json=_cancel_body())
        assert response.status_code == 500

    def test_cancel_updated_plan_not_found_returns_500(self) -> None:
        """Given plan updated but not readable after, Then 500."""
        repo = AsyncMock()
        plan = _make_plan_row(status="armed")
        repo.get_execution_plan = AsyncMock(side_effect=[plan, None])
        repo.update_execution_plan_status = AsyncMock(return_value=1)
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")
        client = _create_client(repo)
        response = client.post("/api/trailing-stops/ts-1/cancel", json=_cancel_body())
        assert response.status_code == 500

    def test_cancel_venue_lookup_failure_continues(self) -> None:
        """Given exchange order ID lookup fails, Then cancel proceeds with None."""
        repo = AsyncMock()
        plan = _make_plan_row(status="active")
        plan["params"]["child_client_order_ids"] = ["child-1"]

        cancelled_plan = dict(plan)
        cancelled_plan["status"] = "cancel_requested"
        repo.get_execution_plan = AsyncMock(side_effect=[plan, cancelled_plan])
        repo.update_execution_plan_status = AsyncMock(return_value=1)
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")
        repo.get_exchange_order_id_for_client_order_id = AsyncMock(
            side_effect=RuntimeError("lookup failed")
        )
        repo.insert_trade_command = AsyncMock(return_value=1)

        client = _create_client(repo)
        executor = client.app.state.plan_executor
        executor._extract_child_ids = MagicMock(return_value=["child-1"])

        response = client.post("/api/trailing-stops/ts-1/cancel", json=_cancel_body())
        assert response.status_code == 200
        cmd = repo.insert_trade_command.call_args.args[0]
        assert cmd["exchange_order_id"] is None

    def test_cancel_compensation_failure_still_raises_500(self) -> None:
        """Given compensation to failed also fails, Then 500."""
        repo = AsyncMock()
        plan = _make_plan_row(status="active")
        plan["params"]["child_client_order_ids"] = ["child-1"]
        repo.get_execution_plan = AsyncMock(return_value=plan)
        repo.update_execution_plan_status = AsyncMock(
            side_effect=[1, RuntimeError("compensation failed")]
        )
        repo.get_exchange_order_id_for_client_order_id = AsyncMock(return_value="ex-1")
        repo.insert_trade_command = AsyncMock(side_effect=RuntimeError("DB down"))

        client = _create_client(repo)
        executor = client.app.state.plan_executor
        executor._extract_child_ids = MagicMock(return_value=["child-1"])

        response = client.post("/api/trailing-stops/ts-1/cancel", json=_cancel_body())
        assert response.status_code == 500

    def test_cancel_child_without_native_instrument_skipped(self) -> None:
        """Given child without native_instrument in params, Then child skipped."""
        repo = AsyncMock()
        plan = _make_plan_row(status="active")
        plan["params"] = {"child_client_order_ids": ["child-1"]}

        cancelled_plan = dict(plan)
        cancelled_plan["status"] = "cancel_requested"
        repo.get_execution_plan = AsyncMock(side_effect=[plan, cancelled_plan])
        repo.update_execution_plan_status = AsyncMock(return_value=1)
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")

        client = _create_client(repo)
        executor = client.app.state.plan_executor
        executor._extract_child_ids = MagicMock(return_value=["child-1"])

        response = client.post("/api/trailing-stops/ts-1/cancel", json=_cancel_body())
        assert response.status_code == 200
        repo.insert_trade_command.assert_not_called()

    def test_cancel_terminal_returns_409(self) -> None:
        """Given completed plan, Then 409."""
        repo = AsyncMock()
        repo.get_execution_plan = AsyncMock(return_value=_make_plan_row(status="completed"))
        client = _create_client(repo)
        response = client.post("/api/trailing-stops/ts-1/cancel", json=_cancel_body())
        assert response.status_code == 409

    def test_cancel_caps_violation_returns_422(self) -> None:
        """TradingCapsEnforcer rejection maps to 422 caps_violation.

        Given: an active trailing stop with a live child order and a
            stubbed :class:`TradingCapsEnforcer` whose ``guard()``
            raises ``CapsViolationError('max_cancels_per_minute')``,
        When: the client POSTs to the cancel endpoint,
        Then: the response is HTTP 422 with a JSON detail carrying
            ``error_code='caps_violation'`` + the enforcer's
            ``cap_type``/``attempted``/``limit`` — proves the
            error mapping in the cancel path is wired end-to-end.
        """
        repo = AsyncMock()
        plan = _make_plan_row(status="active")
        plan["params"]["child_client_order_ids"] = ["child-1"]
        cancelled_plan = dict(plan)
        cancelled_plan["status"] = "cancel_requested"
        repo.get_execution_plan = AsyncMock(side_effect=[plan, cancelled_plan])
        repo.update_execution_plan_status = AsyncMock(return_value=1)
        repo.get_exchange_order_id_for_client_order_id = AsyncMock(return_value="ex-1")
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")

        stub_enforcer = MagicMock(spec=TradingCapsEnforcer)

        class _GuardCtx:
            async def __aenter__(self) -> None:
                raise CapsViolationError("max_cancels_per_minute", attempted=11.0, limit=10.0)

            async def __aexit__(self, *_args: Any) -> None:
                """Re-raise path exits via context manager protocol."""

        stub_enforcer.guard = MagicMock(return_value=_GuardCtx())

        client = _create_client(repo)
        client.app.state.plan_executor._extract_child_ids = MagicMock(return_value=["child-1"])
        client.app.dependency_overrides[get_caps_enforcer_dependency] = lambda: stub_enforcer
        response = client.post("/api/trailing-stops/ts-1/cancel", json=_cancel_body())
        assert response.status_code == 422
        body = response.json()
        assert body["detail"]["error_code"] == "caps_violation"
        assert body["detail"]["cap_type"] == "max_cancels_per_minute"


class TestGetTrailingStop:
    """Tests for GET /api/trailing-stops/{id}."""

    def test_get_success(self) -> None:
        """Given existing plan, Then 200."""
        repo = AsyncMock()
        repo.get_execution_plan = AsyncMock(return_value=_make_plan_row())
        client = _create_client(repo)
        response = client.get("/api/trailing-stops/ts-1")
        assert response.status_code == 200
        assert response.json()["payload"]["plan_type"] == "trailing_stop"

    def test_get_not_found_returns_404(self) -> None:
        """Given nonexistent plan, Then 404."""
        repo = AsyncMock()
        repo.get_execution_plan = AsyncMock(return_value=None)
        client = _create_client(repo)
        response = client.get("/api/trailing-stops/nonexistent")
        assert response.status_code == 404

    def test_get_wrong_plan_type_returns_404(self) -> None:
        """Given bracket plan accessed via trailing-stop route, Then 404."""
        repo = AsyncMock()
        bracket_plan = _make_plan_row()
        bracket_plan["plan_type"] = "bracket"
        repo.get_execution_plan = AsyncMock(return_value=bracket_plan)
        client = _create_client(repo)
        response = client.get("/api/trailing-stops/ts-1")
        assert response.status_code == 404


class TestGetTrailingStopByCycle:
    """Tests for GET /api/trailing-stops/by-cycle/{id}."""

    def test_by_cycle_no_trailing_stop(self) -> None:
        """Given no active trailing stop for cycle, Then message payload."""
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=_make_cycle_row())
        client = _create_client(repo)
        response = client.get("/api/trailing-stops/by-cycle/cycle-1")
        assert response.status_code == 200
        assert response.json()["payload"] == "none"

    def test_by_cycle_not_found_returns_404(self) -> None:
        """Given nonexistent cycle, Then 404."""
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=None)
        client = _create_client(repo)
        response = client.get("/api/trailing-stops/by-cycle/nonexistent")
        assert response.status_code == 404

    def test_by_cycle_with_active_trailing_stop(self) -> None:
        """Given active trailing stop for cycle, Then state payload."""
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=_make_cycle_row())
        plan = _make_plan_row()
        app = create_app()
        app.router.lifespan_context = _noop_lifespan
        app.state.rest_tracker = SequenceTracker()

        mock_executor = MagicMock()
        mock_executor.plans = {"ts-1": plan}
        mock_executor.evaluators = {}
        app.state.plan_executor = mock_executor

        def skip_csrf() -> None:
            return None

        def skip_auth() -> AuthPrincipal:
            return AuthPrincipal(username="test_user", role=UserRole.ADMIN)

        app.dependency_overrides[validate_csrf_token] = skip_csrf
        app.dependency_overrides[require_authentication] = skip_auth
        app.dependency_overrides[get_repository_dependency] = lambda: repo

        client = TestClient(app)
        response = client.get("/api/trailing-stops/by-cycle/cycle-1")
        assert response.status_code == 200
        data = response.json()
        assert data["payload"]["plan_public_id"] == "ts-1"
        assert data["payload"]["trailing_pct"] == 5.0
        assert data["payload"]["peak_price"] == 0.0
        assert data["payload"]["current_stop"] == 0.0

    def test_by_cycle_no_match_different_cycle_id(self) -> None:
        """Given trailing stop for different cycle, Then message payload."""
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=_make_cycle_row())
        plan = _make_plan_row()
        plan["position_cycle_public_id"] = "cycle-other"

        app = create_app()
        app.router.lifespan_context = _noop_lifespan
        app.state.rest_tracker = SequenceTracker()

        mock_executor = MagicMock()
        mock_executor.plans = {"ts-1": plan}
        app.state.plan_executor = mock_executor

        def skip_csrf() -> None:
            return None

        def skip_auth() -> AuthPrincipal:
            return AuthPrincipal(username="test_user", role=UserRole.ADMIN)

        app.dependency_overrides[validate_csrf_token] = skip_csrf
        app.dependency_overrides[require_authentication] = skip_auth
        app.dependency_overrides[get_repository_dependency] = lambda: repo

        client = TestClient(app)
        response = client.get("/api/trailing-stops/by-cycle/cycle-1")
        assert response.status_code == 200
        assert response.json()["payload"] == "none"

    def test_by_cycle_with_real_evaluator(self) -> None:
        """Given trailing stop with real evaluator state, Then peak/stop returned."""
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(return_value=_make_cycle_row())
        plan = _make_plan_row()

        evaluator = TrailingStopEvaluator()
        evaluator._state["ts-1"] = {"peak_price": 55000.0, "current_stop": 52250.0}

        app = create_app()
        app.router.lifespan_context = _noop_lifespan
        app.state.rest_tracker = SequenceTracker()

        mock_executor = MagicMock()
        mock_executor.plans = {"ts-1": plan}
        mock_executor.evaluators = {"ts-1": evaluator}
        app.state.plan_executor = mock_executor

        def skip_csrf() -> None:
            return None

        def skip_auth() -> AuthPrincipal:
            return AuthPrincipal(username="test_user", role=UserRole.ADMIN)

        app.dependency_overrides[validate_csrf_token] = skip_csrf
        app.dependency_overrides[require_authentication] = skip_auth
        app.dependency_overrides[get_repository_dependency] = lambda: repo

        client = TestClient(app)
        response = client.get("/api/trailing-stops/by-cycle/cycle-1")
        assert response.status_code == 200
        data = response.json()
        assert data["payload"]["peak_price"] == 55000.0
        assert data["payload"]["current_stop"] == 52250.0


class TestListDecisions:
    """Tests for GET /api/trailing-stops/{id}/decisions."""

    def test_list_decisions_success(self) -> None:
        """Given plan with decisions, Then decisions returned."""
        repo = AsyncMock()
        repo.get_execution_plan = AsyncMock(return_value=_make_plan_row())
        repo.list_execution_plan_decisions = AsyncMock(
            return_value=[
                {
                    "public_id": "dec-1",
                    "timestamp": _ts(),
                    "session_id": "sess-1",
                    "sequence_id": 0,
                    "plan_public_id": "ts-1",
                    "decision_type": "created",
                    "decided_at": _ts(),
                    "trigger_type": "api",
                    "evidence": {},
                    "emitted_command_public_id": None,
                    "new_status": None,
                    "reason": "test",
                    "decision_importance": "action",
                    "source_surface": "api",
                },
            ],
        )
        client = _create_client(repo)
        response = client.get("/api/trailing-stops/ts-1/decisions")
        assert response.status_code == 200
        assert response.json()["count"] == 1

    def test_list_decisions_not_found(self) -> None:
        """Given nonexistent plan, Then 404."""
        repo = AsyncMock()
        repo.get_execution_plan = AsyncMock(return_value=None)
        client = _create_client(repo)
        response = client.get("/api/trailing-stops/nonexistent/decisions")
        assert response.status_code == 404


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

    The plan and cycle rows carry a FOREIGN ``operator_public_id`` by
    default, the shape production rows have: a record-operator narrowing
    reintroduced on a read path would 403 on it before the wallet is
    consulted, so the read assertions below only bite with a non-``None``
    operator here.

    Args:
        operator_public_id: Operator stamped on the plan and cycle rows;
            pass ``None`` for the shape that reaches the wallet gate.

    Returns:
        Repository double whose only visibility of wallet-1 is a read grant.
    """
    repo = AsyncMock()
    repo.get_execution_plan = AsyncMock(
        return_value=_make_plan_row(operator_public_id=operator_public_id)
    )
    repo.get_position_cycle_by_public_id = AsyncMock(
        return_value=_make_cycle_row(operator_public_id=operator_public_id)
    )
    repo.list_accessible_wallets_for_operators = AsyncMock(return_value=[])
    repo.list_readable_wallets_for_user = AsyncMock(return_value=[{"public_id": "wallet-1"}])
    repo.list_execution_plan_decisions = AsyncMock(return_value=[])
    return repo


class TestReadGrantPlaneSeparation:
    """A zero-membership read grant opens the GETs and stays shut on cancel.

    Every other test in this module authenticates as ADMIN, which holds
    global scope and so never performs a wallet lookup at all — meaning
    none of them can tell which plane a trailing-stop route resolves
    through. These tests are the ones that pin it: swap any GET here to
    the trade primitive and it 403s, swap the cancel to the read primitive
    and a mere read grant starts authorizing cancellation.
    """

    def test_read_grant_opens_trailing_stop_detail(self) -> None:
        """GET detail resolves through the read plane.

        Given: an OPERATOR with ZERO operator memberships whose only
            visibility of wallet-1 is a personal read grant, and a plan
            owned by a FOREIGN operator,
        When: the trailing-stop detail endpoint is requested,
        Then: the plan is returned, and the read-plane lookup was asked
            with the caller's user id and the EMPTY operator list.
        """
        repo = _read_granted_repo()
        client = _create_client(repo, principal=_read_granted_principal())
        response = client.get("/api/trailing-stops/ts-1")
        assert response.status_code == 200
        assert response.json()["payload"]["public_id"] == "ts-1"
        call = repo.list_readable_wallets_for_user.await_args
        assert call.args[0] == "user-carol"
        assert call.args[1] == []
        repo.list_accessible_wallets_for_operators.assert_not_awaited()

    def test_read_grant_opens_trailing_stop_decisions(self) -> None:
        """GET decisions resolves through the read plane.

        Given: the same read-granted, membership-less caller and the same
            foreign-operator plan,
        When: the trailing-stop decisions endpoint is requested,
        Then: the audit rows are returned rather than a 403.
        """
        repo = _read_granted_repo()
        client = _create_client(repo, principal=_read_granted_principal())
        response = client.get("/api/trailing-stops/ts-1/decisions")
        assert response.status_code == 200
        assert response.json()["count"] == 0
        repo.list_accessible_wallets_for_operators.assert_not_awaited()

    def test_read_grant_opens_trailing_stop_by_cycle(self) -> None:
        """GET by-cycle resolves through the read plane.

        Given: the same caller and a cycle on the read-granted wallet owned
            by a foreign operator,
        When: the by-cycle live-state endpoint is requested,
        Then: the endpoint answers instead of refusing, and the read-plane
            lookup is the one that authorized it.
        """
        repo = _read_granted_repo()
        client = _create_client(repo, principal=_read_granted_principal())
        response = client.get("/api/trailing-stops/by-cycle/cycle-1")
        assert response.status_code == 200
        assert response.json()["payload"] == "none"
        repo.list_readable_wallets_for_user.assert_awaited()
        repo.list_accessible_wallets_for_operators.assert_not_awaited()

    def test_read_grant_is_refused_on_trailing_stop_cancel(self) -> None:
        """POST cancel resolves through the trade plane and refuses.

        Given: the same read-granted caller and the same foreign-operator
            plan they can successfully GET,
        When: the trailing-stop cancel endpoint is posted to,
        Then: HTTP 403 is returned by the trade-plane operator check, and
            the read-grant union was never consulted.
        """
        repo = _read_granted_repo()
        client = _create_client(repo, principal=_read_granted_principal())
        response = client.post("/api/trailing-stops/ts-1/cancel", json=_cancel_body())
        assert response.status_code == 403
        assert response.json()["detail"] == "Operator not in accessible set"
        repo.list_readable_wallets_for_user.assert_not_awaited()
        repo.update_execution_plan_status.assert_not_awaited()

    def test_read_grant_is_refused_on_cancel_of_operatorless_plan(self) -> None:
        """The trade-plane WALLET gate refuses too, not just the operator gate.

        Given: the same caller and an operator-less plan, so the trade
            resolver reaches its wallet check instead of stopping at the
            operator check,
        When: the trailing-stop cancel endpoint is posted to,
        Then: HTTP 403 comes from the wallet gate, which consulted the
            operator-only lookup and never the read-grant union.
        """
        repo = _read_granted_repo(operator_public_id=None)
        client = _create_client(repo, principal=_read_granted_principal())
        response = client.post("/api/trailing-stops/ts-1/cancel", json=_cancel_body())
        assert response.status_code == 403
        assert response.json()["detail"] == "Wallet not in accessible set"
        repo.list_accessible_wallets_for_operators.assert_awaited()
        repo.list_readable_wallets_for_user.assert_not_awaited()
        repo.update_execution_plan_status.assert_not_awaited()


class TestCreateTrailingStopCurrentPriceValidation:
    """Reject trailing stops whose initial stop is already breached at current price."""

    @pytest.mark.parametrize(
        "case",
        [
            ("long", 1.0, 47500.0, 5.0, 0.0, 422),
            ("long", 1.0, 46000.0, 5.0, 0.0, 422),
            ("long", 1.0, 48000.0, 5.0, 0.0, 200),
            ("long", 1.0, 46000.0, 5.0, 5.0, 200),
            ("short", -1.0, 52500.0, 5.0, 0.0, 422),
            ("short", -1.0, 54000.0, 5.0, 0.0, 422),
            ("short", -1.0, 52000.0, 5.0, 0.0, 200),
        ],
    )
    def test_create_trailing_stop_rejects_immediately_triggered_stop(
        self,
        case: tuple[str, float, float, float, float, int],
    ) -> None:
        """Refuse trailing stops that would fire on the first tick at current price.

        Given: An open position with entry 50000 and a fresh current mark.
        When: Creating a trailing stop whose immediate initial stop is already
            breached (or not breached / gated by ``min_lock_pct > 0``).
        Then: Immediately-triggered stops return 422; un-triggered ones return 200.
        """
        direction, quantity, mark_price, trailing_pct, min_lock_pct, expected_status = case
        repo = AsyncMock()
        repo.get_position_cycle_by_public_id = AsyncMock(
            return_value={**_make_cycle_row(), "direction": direction}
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
                    "marked_at": datetime.now(UTC) - timedelta(seconds=10),
                    "mark_stale": False,
                    "position_cycle_public_id": "cycle-1",
                }
            ]
        )
        repo.get_active_latest_1m_candle_price = AsyncMock(return_value=None)
        repo.insert_execution_plan = AsyncMock(return_value=(1, "ts-1"))
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")
        repo.get_execution_plan = AsyncMock(return_value=_make_plan_row())
        client = _create_client(repo)
        response = client.post(
            "/api/trailing-stops",
            json=_create_body(trailing_pct=trailing_pct, min_lock_pct=min_lock_pct),
        )
        assert response.status_code == expected_status
        client.close()

    def test_create_trailing_stop_arms_when_mark_age_unknown_and_candle_query_fails(self) -> None:
        """Trailing-stop creation succeeds when mark age is unknown and candle DB lookup errors.

        Given: A long position with ``marked_at=None`` and a repo whose
            ``get_active_latest_1m_candle_price`` raises ``OSError``.
        When: Creating a trailing stop.
        Then: Creation succeeds (200) rather than refusing or returning 500.
        """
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
                    "mark_price": 46000.0,
                    "marked_at": None,
                    "mark_stale": False,
                    "position_cycle_public_id": "cycle-1",
                }
            ]
        )
        repo.get_active_latest_1m_candle_price = AsyncMock(side_effect=OSError("db unavailable"))
        repo.insert_execution_plan = AsyncMock(return_value=(1, "ts-1"))
        repo.insert_execution_plan_decision = AsyncMock(return_value="dec-1")
        repo.get_execution_plan = AsyncMock(return_value=_make_plan_row())
        client = _create_client(repo)
        response = client.post(
            "/api/trailing-stops",
            json=_create_body(trailing_pct=5.0, min_lock_pct=0.0),
        )
        assert response.status_code == 200
        client.close()
