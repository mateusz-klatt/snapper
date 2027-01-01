"""Backtest configuration and fingerprinting.

Defines the configuration schema for launching backtests and a
deterministic fingerprint function for dedup/cache-hit detection.
"""

import hashlib
import json
from datetime import datetime
from enum import StrEnum

from pydantic import field_validator

from snapper.api.schemas.base import StrictBody
from snapper.application.backtest.calendar import parse_timeframe
from snapper.application.backtest.options import BacktestOptions
from snapper.application.backtest.options import backtest_options
from snapper.application.backtest.options import native_futures_feed
from snapper.application.backtest.options import strategy_only_params
from snapper.application.backtest.options import validate_backtest_params
from snapper.config.settings import get_bootstrap_settings
from snapper.core.json_types import JsonObject
from snapper.core.types import ExchangeEnum
from snapper.core.types import OrderExchange
from snapper.strategies.factory import StrategyFactory

_MAX_BPS = 500


class BacktestExecutionMode(StrEnum):
    """How candle data is fed to the strategy."""

    DIRECT_DB = "direct_db"
    ZMQ_REPLAY = "zmq_replay"


class BacktestFillModel(StrEnum):
    """Simulated fill model for backtest trades."""

    MARKET = "market"


class BacktestConfig(StrictBody):
    """Configuration for launching a backtest run.

    Attributes:
        strategy_class: Registered strategy class name.
        instruments: Map of exchange -> list of instruments.
        start_date: Backtest period start.
        end_date: Backtest period end.
        wallet_public_id: Multi-tenant scoping.
        operator_public_id: Optional operator scope.
        execution_mode: Candle feed mode.
        initial_balance: Starting cash balance.
        strategy_params: Strategy parameters and optional reserved engine options.
        timeframe: Candle timeframe (e.g., "1h", "15m").
        fill_model: Simulated fill model.
        slippage_bps: Slippage in basis points.
        commission_bps: Commission in basis points. Required, so that no run
            leaves out its fees by accident. Zero means no fee. See
            ``resolve_commission_bps`` for the default of a new run.
        target_execution_exchange: Optional order-capable venue that
            simulated fills are attributed to in cross-asset runs. When
            ``None`` (default) fills are attributed to the source
            candle's exchange.
            When set, the batch_processor substitutes this venue +
            ``signal.instrument`` at fill time so observe-one /
            trade-another strategies (e.g. MNQU6-CME observation →
            BTC-USD/kraken fill) record trades against the intended
            target venue rather than the source feed.
    """

    strategy_class: str
    instruments: dict[str, list[str]]
    start_date: datetime
    end_date: datetime
    wallet_public_id: str
    operator_public_id: str | None = None
    execution_mode: BacktestExecutionMode = BacktestExecutionMode.DIRECT_DB
    initial_balance: float = 10_000.0
    strategy_params: JsonObject = {}
    timeframe: str = "1h"
    fill_model: BacktestFillModel = BacktestFillModel.MARKET
    slippage_bps: float = 0.0
    commission_bps: float
    cancel_poll_ms: int = 500
    target_execution_exchange: OrderExchange | None = None

    _validate_backtest_params = field_validator("strategy_params")(validate_backtest_params)

    @field_validator("timeframe")
    @classmethod
    def validate_timeframe(cls, value: str) -> str:
        """Validate that the interval can drive execution and annualization.

        Args:
            value: Candle interval string.

        Returns:
            The validated interval.
        """
        parse_timeframe(value)
        return value

    @field_validator("cancel_poll_ms")
    @classmethod
    def validate_cancel_poll_ms(cls, v: int) -> int:
        """Cancel poll interval must be positive and bounded.

        Args:
            v: Poll interval in milliseconds.

        Returns:
            Validated poll interval.
        """
        if v <= 0 or v > 60_000:
            raise ValueError("cancel_poll_ms must be in (0, 60000]")
        return v

    @field_validator("slippage_bps", "commission_bps")
    @classmethod
    def validate_bps_bounds(cls, v: float) -> float:
        """Basis-point fields must be in [0, 500].

        Args:
            v: Basis-point value.

        Returns:
            Validated value.
        """
        if v < 0 or v > _MAX_BPS:
            raise ValueError(f"bps fields must be in [0, {_MAX_BPS}]")
        return v

    @field_validator("initial_balance")
    @classmethod
    def validate_initial_balance(cls, v: float) -> float:
        """Initial balance must be positive.

        Args:
            v: Balance value to validate.

        Returns:
            Validated balance.
        """
        if v <= 0:
            raise ValueError("initial_balance must be positive")
        return v

    @field_validator("strategy_class")
    @classmethod
    def validate_strategy_class(cls, v: str) -> str:
        """Validate strategy_class is registered.

        Args:
            v: Strategy class name.

        Returns:
            Validated strategy class name.
        """
        return StrategyFactory.require_backtest_class(v)

    @field_validator("end_date")
    @classmethod
    def validate_date_range(cls, v: datetime, info: object) -> datetime:
        """Validate end_date is after start_date.

        Args:
            v: End date to validate.
            info: Pydantic validation info with prior field values.

        Returns:
            Validated end date.
        """
        data = getattr(info, "data", {})
        start = data.get("start_date")
        if start is not None and v <= start:
            raise ValueError("end_date must be after start_date")
        return v

    @field_validator("instruments")
    @classmethod
    def validate_instruments_non_empty(cls, v: dict[str, list[str]]) -> dict[str, list[str]]:
        """Validate at least one exchange with one instrument.

        Args:
            v: Instruments dict to validate.

        Returns:
            Validated instruments dict.
        """
        if not v:
            raise ValueError("instruments must contain at least one exchange")
        for exchange, symbols in v.items():
            if not symbols:
                raise ValueError(f"Exchange '{exchange}' must have at least one instrument")
        return v


def effective_backtest_options(config: BacktestConfig) -> BacktestOptions:
    """Resolve the default funding policy for the run's observed and execution venues."""
    options = backtest_options(config.strategy_params)
    if "accrue_funding" in options.model_fields_set:
        return options
    native_kraken_futures = any(
        instruments and native_futures_feed(exchange, config.target_execution_exchange)
        for exchange, instruments in config.instruments.items()
    )
    return options.model_copy(update={"accrue_funding": native_kraken_futures})


def compute_fingerprint(
    config: BacktestConfig,
    snapshot_as_of: datetime | None = None,
    warmup_bars: int = 0,
    buffer_size: int = 0,
    *,
    for_pairing: bool = False,
) -> str:
    """Compute deterministic SHA-256 fingerprint for a backtest configuration.

    Used for dedup detection (``for_pairing=False``, the default) and
    for auto-pair comparison (``for_pairing=True``).
    When ``for_pairing=True``, fields that do NOT affect
    comparability are excluded from the serialised payload so two
    runs with the same business config but different execution modes
    or ephemeral knobs hash to the same value
    ``execution_mode`` — Direct-DB and ZMQ replay are considered
      comparable at the engine-output level.
    ``snapshot_as_of`` — per-invocation noise, not a config
      attribute.
    ``warmup_bars`` / ``buffer_size`` — ephemeral engine knobs.
    ``fill_model``, ``slippage_bps``, and ``commission_bps`` ARE
    included in both hashes along with the normalized execution options.
    A simulation version prevents old results from pairing with the
    next-open and net-PnL engine.

    Args:
        config: Backtest configuration.
        snapshot_as_of: Data snapshot timestamp (None = latest).
        warmup_bars: Number of warm-up candle bars.
        buffer_size: Additional buffer bars.
        for_pairing: flag — when True, produce the
            pairing-stable hash by omitting execution_mode +
            snapshot_as_of + warmup_bars + buffer_size.

    Returns:
        Hex SHA-256 digest.
    """
    normalized_instruments = {k: sorted(v) for k, v in sorted(config.instruments.items())}
    payload: JsonObject = {
        "simulation_version": 3,
        "strategy_class": config.strategy_class,
        "instruments": {venue: list(symbols) for venue, symbols in normalized_instruments.items()},
        "start_date": config.start_date.isoformat(),
        "end_date": config.end_date.isoformat(),
        "initial_balance": config.initial_balance,
        "strategy_params": strategy_only_params(config.strategy_params),
        "execution_options": effective_backtest_options(config).model_dump(mode="json"),
        "timeframe": config.timeframe,
        "fill_model": config.fill_model,
        "slippage_bps": config.slippage_bps,
        "commission_bps": config.commission_bps,
    }
    if config.target_execution_exchange is not None:
        payload["target_execution_exchange"] = str(config.target_execution_exchange)
    if not for_pairing:
        payload["execution_mode"] = config.execution_mode
        payload["snapshot_as_of"] = snapshot_as_of.isoformat() if snapshot_as_of else None
        payload["warmup_bars"] = warmup_bars
        payload["buffer_size"] = buffer_size
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def resolve_commission_bps(
    commission_bps: float | None,
    exchange: str,
    target_execution_exchange: str | None = None,
) -> float:
    """Fix the commission of a new run, with the fee of its venue as the default.

    Whoever creates a run calls this once and stores the result. The commission is
    part of the run's identity, so a later change of the settings must not reach it.
    The default comes from the same settings that paper trading charges. A paper
    target has no fee of its own: it costs what the venue of the prices costs.

    Args:
        commission_bps: Commission that the caller named, or None. Zero means no fee.
        exchange: Venue that the candles come from.
        target_execution_exchange: Venue that the fills belong to, if it is another.

    Returns:
        Commission in basis points that the run stores and charges.

    Raises:
        ValueError: When the venue's fee is above the limit of a backtest.
    """
    if commission_bps is not None:
        return commission_bps
    target = target_execution_exchange
    venue = exchange if target in (None, ExchangeEnum.PAPER) else target
    fee = get_bootstrap_settings().venue_fee_bps(venue)
    if fee > _MAX_BPS:
        raise ValueError(
            f"the fee of {venue} is {fee:g} bps, but a backtest takes at most {_MAX_BPS}; "
            "name a commission"
        )
    return fee


def resolve_strategy_outputs(config: BacktestConfig) -> list[str]:
    """Derive strategy output instruments for a backtest run.

    When ``target_execution_exchange`` is set and maps to a non-empty list
    of instruments in ``config.instruments``, only that target venue's
    instruments are exposed as outputs so observation-only feeds do not
    collide with output tradeability checks or single-output constructors.
    Otherwise all configured instruments are returned in insertion order.

    Args:
        config: Backtest configuration.

    Returns:
        Ordered list of strategy output instrument symbols.
    """
    if config.target_execution_exchange is not None:
        target_instruments = config.instruments.get(config.target_execution_exchange)
        if target_instruments:
            return list(target_instruments)
    outputs: list[str] = []
    for instruments in config.instruments.values():
        outputs.extend(instruments)
    return outputs
