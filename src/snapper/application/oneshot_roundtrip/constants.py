"""Shared limits and phase names for the one-shot round trip."""

import math
from datetime import datetime
from datetime import timedelta
from decimal import Decimal

from snapper.application.oneshot_roundtrip.records import PriceSnapshot

PHASE_BUY_SENT = "buy_sent"
PHASE_BUY_FILLED = "buy_filled"
PHASE_SELL_SENT = "sell_sent"
PHASE_DONE = "done"
OUTCOME_SUCCESS = "success"
OUTCOME_INCIDENT = "incident"
PRICE_MAX_AGE = timedelta(seconds=15)
LEG_DEADLINE = timedelta(minutes=3)
TERMINAL_COMMAND_STATUSES = frozenset({"filled", "rejected", "cancelled", "expired", "failed"})
BAD_COMMAND_STATUSES = frozenset({"rejected", "cancelled", "expired", "failed"})
OPEN_ORDER_STATUSES = frozenset({"pending", "open", "pending_new", "new", "partially_filled"})
TERMINAL_ORDER_STATUSES = frozenset({"closed", "canceled", "expired", "filled"})
TERMINAL_VENUE_STATUSES = frozenset(
    {"filled", "closed", "canceled", "cancelled", "rejected", "expired", "failed"}
)
LIVE_TRADING_MODE_KEY = "live_trading_mode"
BUY_REASON = "oneshot-buy"
FLAT_REASON = "oneshot-flat"


def decimal_text(value: Decimal) -> str:
    """Render an exact decimal without binary float noise.

    Args:
        value: Finite decimal to store.

    Returns:
        Fixed-point text.
    """
    return format(value, "f")


def acceptable_price(snapshot: PriceSnapshot | None, now: datetime) -> float | None:
    """Return a price both the venue and this process have seen within 15 seconds.

    Args:
        snapshot: Last callback snapshot.
        now: Poll time.

    Returns:
        The price when origin, delay, and both ages are acceptable.
    """
    if snapshot is None or snapshot.origin != "live" or snapshot.delayed:
        return None
    if snapshot.replay_window_start is not None or snapshot.replay_window_end is not None:
        return None
    if not math.isfinite(snapshot.price) or snapshot.price <= 0:
        return None
    if snapshot.source_at > now or snapshot.received_at > now:
        return None
    if now - snapshot.source_at > PRICE_MAX_AGE or now - snapshot.received_at > PRICE_MAX_AGE:
        return None
    return snapshot.price


def stored_decimal(value: str) -> Decimal:
    """Read an exact decimal stored as text.

    Args:
        value: Fixed-point text from the journal.

    Returns:
        The stored decimal.
    """
    return Decimal(value)
