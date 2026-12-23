"""Tests for backtest API schemas validation."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Any
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest

from snapper.api.schemas.backtest import BacktestCreateBody

NOW = datetime(2026, 4, 14, 12, 0, 0, tzinfo=UTC)
WINDOW_END = NOW + timedelta(days=30)
_MOCK_STRATEGIES: dict[str, Any] = {"sma_cross": MagicMock()}


@patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", _MOCK_STRATEGIES)
class TestBacktestCreateBody:
    """Tests for BacktestCreateBody validators."""

    def test_valid_body(self) -> None:
        """Valid body passes all validators."""
        body = BacktestCreateBody(
            strategy_class="sma_cross",
            instrument_public_id="BTC-USD",
            exchange="kraken",
            start_date=NOW,
            end_date=WINDOW_END,
        )
        assert body.strategy_class == "sma_cross"

    def test_unknown_strategy_raises(self) -> None:
        """Unknown strategy_class raises ValueError."""
        with pytest.raises(ValueError, match="Unknown strategy class"):
            BacktestCreateBody(
                strategy_class="nonexistent",
                instrument_public_id="BTC-USD",
                exchange="kraken",
                start_date=NOW,
                end_date=WINDOW_END,
            )

    def test_negative_initial_cash_raises(self) -> None:
        """Negative initial_cash raises ValueError."""
        with pytest.raises(ValueError, match="initial_cash must be positive"):
            BacktestCreateBody(
                strategy_class="sma_cross",
                instrument_public_id="BTC-USD",
                exchange="kraken",
                start_date=NOW,
                end_date=WINDOW_END,
                initial_cash=-100.0,
            )

    def test_end_before_start_raises(self) -> None:
        """end_date before start_date raises ValueError."""
        with pytest.raises(ValueError, match="end_date must be after start_date"):
            BacktestCreateBody(
                strategy_class="sma_cross",
                instrument_public_id="BTC-USD",
                exchange="kraken",
                start_date=WINDOW_END,
                end_date=NOW,
            )

    def test_end_date_validator_allows_missing_peer_data(self) -> None:
        """Direct validator call returns the value when validation info has no data."""
        assert BacktestCreateBody.validate_date_range(NOW, object()) == NOW

    def test_invalid_execution_mode_rejected(self) -> None:
        """Unknown execution_mode is rejected at the API boundary, not the DB."""
        with pytest.raises(ValueError, match="execution_mode must be"):
            BacktestCreateBody(
                strategy_class="sma_cross",
                instrument_public_id="BTC-USD",
                exchange="kraken",
                start_date=NOW,
                end_date=WINDOW_END,
                execution_mode="other",
            )

    def test_invalid_fill_model_rejected(self) -> None:
        """fill_model only accepts 'market'."""
        with pytest.raises(ValueError, match="fill_model must be 'market'"):
            BacktestCreateBody(
                strategy_class="sma_cross",
                instrument_public_id="BTC-USD",
                exchange="kraken",
                start_date=NOW,
                end_date=WINDOW_END,
                fill_model="midpoint",
            )

    def test_negative_slippage_rejected(self) -> None:
        """Negative slippage_bps fails API validation before reaching the DB."""
        with pytest.raises(ValueError, match="bps fields must be in"):
            BacktestCreateBody(
                strategy_class="sma_cross",
                instrument_public_id="BTC-USD",
                exchange="kraken",
                start_date=NOW,
                end_date=WINDOW_END,
                slippage_bps=-1.0,
            )

    def test_commission_can_be_left_to_the_server(self) -> None:
        """An omitted commission and ``null`` both mean the fee of the venue, not zero."""
        payload = {
            "strategy_class": "sma_cross",
            "instrument_public_id": "BTC-USD",
            "exchange": "kraken",
            "start_date": NOW,
            "end_date": WINDOW_END,
        }
        assert BacktestCreateBody.model_validate(payload).commission_bps is None
        explicit = BacktestCreateBody.model_validate({**payload, "commission_bps": None})
        assert explicit.commission_bps is None
        free = BacktestCreateBody.model_validate({**payload, "commission_bps": 0})
        assert free.commission_bps == 0.0

    def test_commission_above_cap_rejected(self) -> None:
        """commission_bps above 500 fails API validation."""
        with pytest.raises(ValueError, match="bps fields must be in"):
            BacktestCreateBody(
                strategy_class="sma_cross",
                instrument_public_id="BTC-USD",
                exchange="kraken",
                start_date=NOW,
                end_date=WINDOW_END,
                commission_bps=600.0,
            )
