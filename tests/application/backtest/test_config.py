"""Tests for BacktestConfig validation and fingerprinting."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from pydantic import ValidationError

from snapper.application.backtest.config import BacktestConfig
from snapper.application.backtest.config import BacktestExecutionMode
from snapper.application.backtest.config import BacktestFillModel
from snapper.application.backtest.config import compute_fingerprint
from snapper.application.backtest.config import resolve_commission_bps
from snapper.config.settings import get_bootstrap_settings
from snapper.core.types import ExchangeEnum
from snapper.strategies.base import BaseStrategy

NOW = datetime(2026, 4, 13, tzinfo=UTC)
END = NOW + timedelta(days=30)

MOCK_STRATEGIES = {"sma_cross": BaseStrategy, "rsi_reversion": BaseStrategy}


def _valid_config(**overrides: object) -> dict[str, object]:
    """Build a valid BacktestConfig dict with optional overrides."""
    base: dict[str, object] = {
        "strategy_class": "sma_cross",
        "instruments": {"kraken": ["BTC-USD"]},
        "start_date": NOW,
        "end_date": END,
        "wallet_public_id": "w-1",
        "commission_bps": 0.0,
    }
    base.update(overrides)
    return base


class TestBacktestConfigValidation:
    """Tests for BacktestConfig field validation."""

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_valid_config(self) -> None:
        """Valid config passes validation."""
        config = BacktestConfig(**_valid_config())
        assert config.strategy_class == "sma_cross"
        assert config.initial_balance == 10_000.0
        assert config.execution_mode == BacktestExecutionMode.DIRECT_DB
        assert config.fill_model == BacktestFillModel.MARKET

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_valid_config_with_all_fields(self) -> None:
        """Config with all optional fields passes."""
        config = BacktestConfig(
            **_valid_config(
                operator_public_id="op-1",
                initial_balance=50000.0,
                strategy_params={"fast": 10, "slow": 30},
                timeframe="15m",
                slippage_bps=5.0,
                commission_bps=10.0,
            )
        )
        assert config.operator_public_id == "op-1"
        assert config.initial_balance == 50000.0

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", {})
    def test_unknown_strategy_class(self) -> None:
        """Unknown strategy_class raises ValidationError."""
        unknown_strategy_payload = _valid_config()
        with pytest.raises(ValidationError, match="Unknown strategy class"):
            BacktestConfig(**unknown_strategy_payload)

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_end_date_before_start_date(self) -> None:
        """end_date <= start_date raises ValidationError."""
        past_end_date_payload = _valid_config(end_date=NOW - timedelta(days=1))
        with pytest.raises(ValidationError, match="end_date must be after"):
            BacktestConfig(**past_end_date_payload)

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_end_date_equals_start_date(self) -> None:
        """end_date == start_date raises ValidationError."""
        equal_dates_payload = _valid_config(end_date=NOW)
        with pytest.raises(ValidationError, match="end_date must be after"):
            BacktestConfig(**equal_dates_payload)

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_empty_instruments(self) -> None:
        """Empty instruments dict raises ValidationError."""
        empty_instruments_payload = _valid_config(instruments={})
        with pytest.raises(ValidationError, match="at least one exchange"):
            BacktestConfig(**empty_instruments_payload)

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_exchange_with_empty_symbols(self) -> None:
        """Exchange with empty symbol list raises ValidationError."""
        empty_symbols_payload = _valid_config(instruments={"kraken": []})
        with pytest.raises(ValidationError, match="at least one instrument"):
            BacktestConfig(**empty_symbols_payload)

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_negative_initial_balance(self) -> None:
        """Negative initial_balance raises ValidationError."""
        negative_balance_payload = _valid_config(initial_balance=-100)
        with pytest.raises(ValidationError, match="initial_balance must be positive"):
            BacktestConfig(**negative_balance_payload)

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_zero_initial_balance(self) -> None:
        """Zero initial_balance raises ValidationError."""
        zero_balance_payload = _valid_config(initial_balance=0)
        with pytest.raises(ValidationError, match="initial_balance must be positive"):
            BacktestConfig(**zero_balance_payload)

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_negative_slippage(self) -> None:
        """Negative slippage_bps raises ValidationError."""
        negative_slippage_payload = _valid_config(slippage_bps=-1)
        with pytest.raises(ValidationError, match="bps fields must be in"):
            BacktestConfig(**negative_slippage_payload)

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_negative_commission(self) -> None:
        """Negative commission_bps raises ValidationError."""
        negative_commission_payload = _valid_config(commission_bps=-1)
        with pytest.raises(ValidationError, match="bps fields must be in"):
            BacktestConfig(**negative_commission_payload)

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_commission_has_no_silent_default(self) -> None:
        """A config that names no commission is refused instead of running without fees."""
        payload = _valid_config()
        del payload["commission_bps"]
        with pytest.raises(ValidationError, match="commission_bps"):
            BacktestConfig(**payload)

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_slippage_above_cap(self) -> None:
        """slippage_bps above 500 raises ValidationError."""
        excessive_slippage_payload = _valid_config(slippage_bps=501)
        with pytest.raises(ValidationError, match="bps fields must be in"):
            BacktestConfig(**excessive_slippage_payload)

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_zmq_replay_now_accepted(self) -> None:
        """ZMQ_REPLAY mode is accepted at schema level."""
        config = BacktestConfig(**_valid_config(execution_mode=BacktestExecutionMode.ZMQ_REPLAY))
        assert config.execution_mode == BacktestExecutionMode.ZMQ_REPLAY

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_cancel_poll_ms_must_be_positive(self) -> None:
        """cancel_poll_ms <= 0 raises ValidationError."""
        zero_poll_payload = _valid_config(cancel_poll_ms=0)
        with pytest.raises(ValidationError, match="cancel_poll_ms must be in"):
            BacktestConfig(**zero_poll_payload)

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_cancel_poll_ms_upper_bound(self) -> None:
        """cancel_poll_ms above 60000 raises ValidationError."""
        excessive_poll_payload = _valid_config(cancel_poll_ms=60_001)
        with pytest.raises(ValidationError, match="cancel_poll_ms must be in"):
            BacktestConfig(**excessive_poll_payload)


class TestResolveCommission:
    """The commission of a new run: named by the caller, or the fee of its venue."""

    @pytest.fixture(autouse=True)
    def paper_fees(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Set both paper fees, so that a local ``.env`` does not matter."""
        monkeypatch.setattr(get_bootstrap_settings(), "paper_fee_bps", 29.0)
        monkeypatch.setattr(get_bootstrap_settings(), "paper_futures_fee_bps", 3.0)

    @pytest.mark.parametrize(
        ("exchange", "target", "fee"),
        [
            (ExchangeEnum.KRAKEN, None, 29.0),
            (ExchangeEnum.POLYGON, None, 29.0),
            (ExchangeEnum.KRAKEN_FUTURES, None, 3.0),
            (ExchangeEnum.KRAKEN, ExchangeEnum.KRAKEN_FUTURES, 3.0),
            (ExchangeEnum.KRAKEN_FUTURES, ExchangeEnum.KRAKEN, 29.0),
            (ExchangeEnum.KRAKEN_FUTURES, ExchangeEnum.PAPER, 3.0),
            (ExchangeEnum.KRAKEN, ExchangeEnum.PAPER, 29.0),
        ],
    )
    def test_default_is_the_fee_of_the_venue_that_fills(
        self, exchange: str, target: str | None, fee: float
    ) -> None:
        """Take the target's fee, or the feed's when the target is paper or not set.

        Given: Different fees for Kraken Futures and for everything else,
        When: A run names no commission,
        Then: It gets exactly the configured number of the venue that fills it.
        """
        assert resolve_commission_bps(None, exchange, target) == fee

    @pytest.mark.parametrize("venue", list(ExchangeEnum))
    def test_default_is_what_paper_trading_charges(self, venue: ExchangeEnum) -> None:
        """Paper trading and a backtest charge the same rate on every venue."""
        rate = resolve_commission_bps(None, venue) / 10_000.0
        assert rate == get_bootstrap_settings().paper_fee_rate(venue)

    @pytest.mark.parametrize("named", [0.0, 7.5])
    def test_named_commission_wins(self, named: float) -> None:
        """Keep what the caller named. Zero is a choice, not a missing value."""
        assert resolve_commission_bps(named, ExchangeEnum.KRAKEN) == named

    def test_fee_above_the_limit_is_refused(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Refuse a configured fee that a run cannot store, unless a commission is named.

        Given: A paper fee of 600 basis points, more than a backtest accepts,
        When: A run names no commission,
        Then: The error names the venue and its fee, and a named commission still works.
        """
        monkeypatch.setattr(get_bootstrap_settings(), "paper_fee_bps", 600.0)
        with pytest.raises(ValueError, match="fee of kraken is 600 bps"):
            resolve_commission_bps(None, ExchangeEnum.KRAKEN)
        assert resolve_commission_bps(500.0, ExchangeEnum.KRAKEN) == 500.0


class TestFingerprint:
    """Tests for compute_fingerprint determinism."""

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_same_config_same_fingerprint(self) -> None:
        """Same config produces identical fingerprint."""
        config = BacktestConfig(**_valid_config())
        fp1 = compute_fingerprint(config)
        fp2 = compute_fingerprint(config)
        assert fp1 == fp2

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_different_params_different_fingerprint(self) -> None:
        """Different strategy_params produce different fingerprints."""
        config1 = BacktestConfig(**_valid_config(strategy_params={"fast": 10}))
        config2 = BacktestConfig(**_valid_config(strategy_params={"fast": 20}))
        assert compute_fingerprint(config1) != compute_fingerprint(config2)

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_snapshot_affects_fingerprint(self) -> None:
        """Different snapshot_as_of produces different fingerprint."""
        config = BacktestConfig(**_valid_config())
        fp1 = compute_fingerprint(config, snapshot_as_of=NOW)
        fp2 = compute_fingerprint(config, snapshot_as_of=NOW + timedelta(hours=1))
        assert fp1 != fp2

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_fingerprint_is_hex_sha256(self) -> None:
        """Fingerprint is a 64-char hex string (SHA-256)."""
        config = BacktestConfig(**_valid_config())
        fp = compute_fingerprint(config)
        assert len(fp) == 64
        assert all(c in "0123456789abcdef" for c in fp)


class TestRequiredCandleHistory:
    """Tests for BaseStrategy.required_candle_history default."""

    def test_default_returns_zero(self) -> None:
        """BaseStrategy.required_candle_history returns 0 by default."""
        mock_strategy = MagicMock(spec=BaseStrategy)
        result = BaseStrategy.required_candle_history(mock_strategy)
        assert result == 0


class TestTargetExecutionExchange:
    """Tests for BacktestConfig.target_execution_exchange (cross-asset carrier)."""

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_target_execution_exchange_defaults_to_none(self) -> None:
        """Default config has target_execution_exchange=None (backward compat).

        Given: a config constructed without the field,
        When: BacktestConfig is built,
        Then: target_execution_exchange is None so fills attribute to the
            source candle's exchange (byte-identical legacy path).
        """
        config = BacktestConfig(**_valid_config())
        assert config.target_execution_exchange is None

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_target_execution_exchange_accepts_order_capable_venue(self) -> None:
        """Target exchange accepts a value inside the OrderExchange Literal.

        Given: target_execution_exchange='kraken',
        When: the config is constructed,
        Then: the field carries the string value (serialized from the
            OrderExchange enum literal).
        """
        config = BacktestConfig(**_valid_config(target_execution_exchange="kraken"))
        assert config.target_execution_exchange == "kraken"

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_target_execution_exchange_rejects_unknown_value(self) -> None:
        """Unknown exchange strings are rejected by Pydantic Literal validation.

        Given: target_execution_exchange='not_a_real_exchange',
        When: BacktestConfig is built,
        Then: Pydantic raises ValidationError because 'not_a_real_exchange'
            is not a member of the OrderExchange Literal (paper/kraken/
            kraken_futures/walutomat).
        """
        unknown_exchange_payload = _valid_config(target_execution_exchange="not_a_real_exchange")
        with pytest.raises(ValidationError):
            BacktestConfig(**unknown_exchange_payload)

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_target_execution_exchange_rejects_market_data_only_venue(self) -> None:
        """Market-data-only venues (kraken_equities) are rejected.

        Given: target_execution_exchange='kraken_equities',
        When: BacktestConfig is built,
        Then: Pydantic raises ValidationError — OrderExchange excludes
            kraken_equities (which is feed-only, not order-capable).
        """
        feed_only_exchange_payload = _valid_config(target_execution_exchange="kraken_equities")
        with pytest.raises(ValidationError):
            BacktestConfig(**feed_only_exchange_payload)


class TestTargetExecutionExchangeFingerprint:
    """Fingerprint stability vs. target_execution_exchange sensitivity."""

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_fingerprint_unaffected_by_none_target_exchange(self) -> None:
        """Default-None target exchange does not change the fingerprint.

        Given: two configs — one without field (default None), one with
            target_execution_exchange=None explicitly,
        When: fingerprints are computed,
        Then: both produce the byte-identical hash, matching pre-v1.2
            legacy runs (dedup cache remains valid).
        """
        c1 = BacktestConfig(**_valid_config())
        c2 = BacktestConfig(**_valid_config(target_execution_exchange=None))
        assert compute_fingerprint(c1) == compute_fingerprint(c2)

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_fingerprint_changes_when_target_exchange_set(self) -> None:
        """An explicit target_execution_exchange produces a different fingerprint.

        Given: a default config vs. a cross-asset config (target='kraken'),
        When: fingerprints are computed,
        Then: the two hashes differ — cross-asset runs are not deduplicated
            against legacy single-venue runs.
        """
        c_default = BacktestConfig(**_valid_config())
        c_cross = BacktestConfig(**_valid_config(target_execution_exchange="kraken"))
        assert compute_fingerprint(c_default) != compute_fingerprint(c_cross)

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_fingerprint_pairing_unaffected_by_none_target_exchange(self) -> None:
        """Pairing-mode fingerprint ignores default-None target exchange.

        Given: two configs with None target exchange,
        When: compute_fingerprint(..., for_pairing=True) is called,
        Then: hashes match — auto-pair detection at backtest_routes.py:348
            still groups legacy runs correctly.
        """
        c1 = BacktestConfig(**_valid_config())
        c2 = BacktestConfig(**_valid_config(target_execution_exchange=None))
        assert compute_fingerprint(c1, for_pairing=True) == compute_fingerprint(
            c2, for_pairing=True
        )

    @patch.dict("snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", MOCK_STRATEGIES)
    def test_fingerprint_pairing_tracks_explicit_target_exchange(self) -> None:
        """Pairing-mode fingerprint differs when target_execution_exchange is set.

        Given: a default config vs. a cross-asset config,
        When: compute_fingerprint(..., for_pairing=True) is called on each,
        Then: hashes differ — cross-asset runs do not auto-pair against
            single-venue baselines.
        """
        c_default = BacktestConfig(**_valid_config())
        c_cross = BacktestConfig(**_valid_config(target_execution_exchange="kraken"))
        assert compute_fingerprint(c_default, for_pairing=True) != compute_fingerprint(
            c_cross, for_pairing=True
        )
