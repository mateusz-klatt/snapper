"""Configuration and rejection codes shared by live order admission."""

from decimal import Decimal
from decimal import DecimalException

from snapper.core.live_halt_risk import LIVE_HALT_REFUSAL_CODES

LIVE_MAX_ORDER_NOTIONAL_EUR = "live_max_order_notional_eur"
LIVE_MARKET_ORDER_NOTIONAL_BUFFER = "live_market_order_notional_buffer"
LIVE_NOTIONAL_DEFAULTS = {
    LIVE_MAX_ORDER_NOTIONAL_EUR: "25",
    LIVE_MARKET_ORDER_NOTIONAL_BUFFER: "0.01",
}
LIVE_ORDER_NOTIONAL_CAP_EXCEEDED = "live_order_notional_cap_exceeded"
LIVE_CAPS_ROW_REQUIRED = "live_caps_row_required"
LIVE_SUBMIT_REFUSAL_CODES = (
    frozenset({LIVE_ORDER_NOTIONAL_CAP_EXCEEDED, LIVE_CAPS_ROW_REQUIRED}) | LIVE_HALT_REFUSAL_CODES
)


class LiveRiskSettingError(ValueError):
    """A live risk policy value is outside its decimal domain."""


def parse_live_risk_setting(key: str, raw: str) -> Decimal:
    """Validate an exact decimal cap or a nonnegative market buffer.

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
    if not value.is_finite() or value < 0 or (key == LIVE_MAX_ORDER_NOTIONAL_EUR and value == 0):
        raise LiveRiskSettingError(
            f"{key} must be finite and {'positive' if key == LIVE_MAX_ORDER_NOTIONAL_EUR else 'nonnegative'}"
        )
    return value
