"""Engine settings carried by the existing backtest parameter object."""

from pydantic import Field

from snapper.api.schemas.base import StrictBody
from snapper.core.json_types import JsonObject

_OPTIONS_KEY = "_backtest"


class BacktestOptions(StrictBody):
    """Simulation controls stored under strategy_params._backtest.

    Attributes:
        fill_delay_bars: Number of eligible target bars until an open fill.
            Zero selects legacy same-bar-close execution.
        accrue_funding: Apply historical perpetual funding when enabled.
        allow_short: Allow SELL signals from flat to open 1x-collateralized
            short positions instead of being dropped.
    """

    fill_delay_bars: int = Field(default=1, ge=0)
    accrue_funding: bool = False
    allow_short: bool = False


def backtest_options(params: JsonObject) -> BacktestOptions:
    """Parse the simulation settings from the stored parameters.

    Args:
        params: Persisted strategy and engine parameters.

    Returns:
        Validated simulation settings with defaults applied.
    """
    return BacktestOptions.model_validate(params.get(_OPTIONS_KEY, {}))


def strategy_only_params(params: JsonObject) -> JsonObject:
    """Return the parameters passed through to the strategy constructor.

    Args:
        params: Persisted strategy and engine parameters.

    Returns:
        Strategy parameters with the reserved engine entry removed.
    """
    return {key: value for key, value in params.items() if key != _OPTIONS_KEY}


def validate_backtest_params(params: JsonObject) -> JsonObject:
    """Validate engine options while retaining the original persisted parameters.

    Args:
        params: Persisted strategy and engine parameters.

    Returns:
        The original parameters after validating the engine settings.
    """
    backtest_options(params)
    return params
