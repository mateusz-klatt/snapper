"""Configuration and rejection codes shared by live order admission."""

from decimal import Decimal
from decimal import DecimalException

from snapper.core.live_halt_risk import LIVE_CAP_REDUCTION_UNPROVEN
from snapper.core.live_halt_risk import LIVE_HALT_REFUSAL_CODES
from snapper.core.live_halt_risk import LIVE_WALLET_EXIT_CONTESTED
from snapper.core.live_loss_risk import LIVE_LOSS_REFUSAL_CODES
from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_REFUSAL_CODES
from snapper.core.live_wallet_risk import LIVE_SPOT_FINANCING_CONFLICT
from snapper.core.live_wallet_risk import LIVE_WALLET_EXIT_NOT_COVERED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_CAP_EXCEEDED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.live_wallet_risk import LIVE_WALLET_MAX_EXPOSURE_EUR
from snapper.core.live_wallet_risk import LIVE_WALLET_SETTLEMENT_DELAY_SECONDS
from snapper.core.live_wallet_risk import MIN_SETTLEMENT_DELAY_SECONDS

LIVE_TRADING_MODE = "live_trading_mode"
LIVE_TRADING_MODES = ("halted", "reduce_only", "enabled")
"""Every text that the executors accept as the live trading mode."""
LIVE_MAX_ORDER_NOTIONAL_EUR = "live_max_order_notional_eur"
LIVE_MARKET_ORDER_NOTIONAL_BUFFER = "live_market_order_notional_buffer"
LIVE_CAP_REDUCTION_EXEMPTION = "live_cap_reduction_exemption_enabled"
LIVE_CAP_REDUCTION_EXEMPTION_DESCRIPTION = (
    "Allow proven position reductions to exceed live size caps."
)
LIVE_NOTIONAL_DEFAULTS = {
    LIVE_MAX_ORDER_NOTIONAL_EUR: "25",
    LIVE_MARKET_ORDER_NOTIONAL_BUFFER: "0.01",
}
LIVE_ORDER_NOTIONAL_CAP_EXCEEDED = "live_order_notional_cap_exceeded"
LIVE_CAPS_ROW_REQUIRED = "live_caps_row_required"
LIVE_PROTECTIVE_REPLACEMENT_NOT_CURRENT = "live_protective_replacement_not_current"
LIVE_SUBMIT_REFUSAL_CODES = (
    LIVE_HALT_REFUSAL_CODES
    | LIVE_LOSS_REFUSAL_CODES
    | LIVE_MARGIN_RESIDUAL_REFUSAL_CODES
    | frozenset(
        {
            LIVE_ORDER_NOTIONAL_CAP_EXCEEDED,
            LIVE_CAP_REDUCTION_UNPROVEN,
            LIVE_CAPS_ROW_REQUIRED,
            LIVE_PROTECTIVE_REPLACEMENT_NOT_CURRENT,
            LIVE_WALLET_EXPOSURE_CAP_EXCEEDED,
            LIVE_WALLET_EXPOSURE_UNVERIFIABLE,
            LIVE_WALLET_EXIT_CONTESTED,
            LIVE_WALLET_EXIT_NOT_COVERED,
            LIVE_SPOT_FINANCING_CONFLICT,
        }
    )
)
_POSITIVE_SETTINGS = frozenset({LIVE_MAX_ORDER_NOTIONAL_EUR, LIVE_WALLET_MAX_EXPOSURE_EUR})

_MAX_SETTLEMENT_DELAY_SECONDS = 3600


class LiveRiskSettingError(ValueError):
    """A live risk policy value is outside its domain."""


def require_live_trading_mode(raw: str) -> None:
    """Refuse a mode that the executors could not read.

    They compare the stored text exactly. After a typo or a stray line break
    they hold every live order, and nobody is told why.

    Args:
        raw: Text about to be stored as the live trading mode.

    Raises:
        LiveRiskSettingError: The text is not exactly one of the accepted modes.
    """
    if raw not in LIVE_TRADING_MODES:
        raise LiveRiskSettingError(
            f"{LIVE_TRADING_MODE} must be exactly one of: {', '.join(LIVE_TRADING_MODES)}"
        )


def parse_live_risk_setting(key: str, raw: str) -> Decimal:
    """Validate an exact decimal cap, market buffer or settlement delay.

    Args:
        key: Live risk policy setting key.
        raw: Stored decimal text.

    Returns:
        The validated decimal policy value.
    """
    try:
        value = Decimal(raw)
    except DecimalException as exc:
        raise LiveRiskSettingError(f"{key} must be a finite decimal") from exc
    if not value.is_finite() or value < 0 or (key in _POSITIVE_SETTINGS and value == 0):
        raise LiveRiskSettingError(
            f"{key} must be finite and {'positive' if key in _POSITIVE_SETTINGS else 'nonnegative'}"
        )
    if key == LIVE_WALLET_SETTLEMENT_DELAY_SECONDS and not (
        MIN_SETTLEMENT_DELAY_SECONDS <= value <= _MAX_SETTLEMENT_DELAY_SECONDS
    ):
        raise LiveRiskSettingError(
            f"{key} must be from {MIN_SETTLEMENT_DELAY_SECONDS} to {_MAX_SETTLEMENT_DELAY_SECONDS}"
        )
    return value
