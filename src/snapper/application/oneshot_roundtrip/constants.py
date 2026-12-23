"""Shared limits and phase names for the one-shot round trip."""

import math
from datetime import datetime
from datetime import timedelta
from decimal import Decimal

from snapper.application.oneshot_roundtrip.records import PriceSnapshot
from snapper.data.models import read_journal_amount

PHASE_BUY_SENT = "buy_sent"
PHASE_BUY_FILLED = "buy_filled"
PHASE_SELL_SENT = "sell_sent"
PHASE_DONE = "done"
OUTCOME_SUCCESS = "success"
OUTCOME_INCIDENT = "incident"
PRICE_MAX_AGE = timedelta(seconds=15)
BUY_DEADLINE = timedelta(minutes=3)
EXIT_DEADLINE = timedelta(minutes=10)
"""Time from a proven buy to a proven sell.

A sell that is refused before the send costs up to two minutes: its dispatch
TTL, the next reconciliation cycle and a new account read. The lot stays open
meanwhile, so the exit gets time for several attempts. A buy gets only one.
"""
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
BUY_FEE_RATE = Decimal("0.008")
"""Kraken spot taker fee at the entry tier, charged in the quote currency."""
BUY_CASH_BUFFER_RATE = Decimal("0.01")


def fresh_venue_time(source_at: datetime | None, now: datetime) -> bool:
    """Return whether a venue timestamp is within the live price window.

    Args:
        source_at: Timestamp supplied by the venue.
        now: Clock for the current trading decision.

    Returns:
        True when the timestamp is timezone-aware, current, and not in the future.
    """
    return (
        source_at is not None
        and source_at.utcoffset() is not None
        and now - PRICE_MAX_AGE <= source_at <= now
    )


def acceptable_price(
    snapshot: PriceSnapshot | None,
    now: datetime,
    *,
    exchange: str | None = None,
    instrument: str | None = None,
) -> float | None:
    """Return a price whose venue source time is within 15 seconds.

    Args:
        snapshot: Last callback snapshot.
        now: Poll time.
        exchange: Venue the price must name, when the caller has one.
        instrument: Instrument the price must name, when the caller has one.

    Returns:
        The price when origin, venue, instrument, and source age are acceptable.
    """
    if snapshot is None or snapshot.origin != "live" or snapshot.delayed:
        return None
    if snapshot.replay_window_start is not None or snapshot.replay_window_end is not None:
        return None
    if exchange is not None and snapshot.venue != exchange:
        return None
    if instrument is not None and snapshot.instrument != instrument:
        return None
    if not math.isfinite(snapshot.price) or snapshot.price <= 0:
        return None
    if not fresh_venue_time(snapshot.source_at, now) or not fresh_venue_time(
        snapshot.received_at, now
    ):
        return None
    return snapshot.price


def stored_decimal(value: str) -> Decimal:
    """Read an exact decimal stored as text.

    Args:
        value: Fixed-point text from the journal.

    Returns:
        The stored decimal.

    Raises:
        ValueError: The text is not a finite canonical amount that fits the column.
    """
    return read_journal_amount(value)


def projection_matches(position: Decimal, proven: Decimal) -> bool:
    """Compare a float-backed projection with an independently attributed quantity.

    Args:
        position: Decimal representation of the projected float.
        proven: Exact quantity from the journal or a proposed venue lot.

    Returns:
        True when any difference is limited to floating-point accumulation noise.
    """
    return position.is_finite() and abs(position - proven) <= abs(proven) * Decimal("1e-12")
