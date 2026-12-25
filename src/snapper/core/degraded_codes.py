"""Stable codes a component puts in its heartbeat to say what is wrong.

A component reports its free-text reason under ``DEGRADED_REASON_META_KEY``
and one of these codes under ``DEGRADED_CODE_META_KEY``. The
system-degradation alert pages each code as its own episode. For a code in
``RECOVERY_REPORTED_CODES`` a healthy heartbeat can say that the problem is
over, with the code under ``RECOVERED_CODE_META_KEY`` and a free text under
``RECOVERED_REASON_META_KEY``.
"""

from typing import Final

DEGRADED_REASON_META_KEY: Final[str] = "degraded_reason"
DEGRADED_CODE_META_KEY: Final[str] = "degraded_code"
RECOVERED_REASON_META_KEY: Final[str] = "recovered_reason"
RECOVERED_CODE_META_KEY: Final[str] = "recovered_code"

DEGRADED_CANDLES_BEHIND: Final[str] = "candles_behind"
"""A feed finishes the candles it builds from live trades minutes too late."""

DEGRADED_EXIT_UNSETTLED: Final[str] = "exit_unsettled"
"""A live position is still open although its exit was emitted repeatedly."""

DEGRADED_FOREIGN_INVENTORY: Final[str] = "foreign_inventory"
"""A strategy that needs its own wallet found other positions or orders in it."""

DEGRADED_GUARD_FAILED: Final[str] = "guard_failed"
"""The loop that watches a live position failed or timed out."""

DEGRADED_INTEGRITY_FINDINGS: Final[str] = "integrity_findings"
"""The recorded trades contradict each other."""

DEGRADED_INVENTORY_UNAVAILABLE: Final[str] = "inventory_unavailable"
"""The wallet's positions and orders cannot be read."""

DEGRADED_MONITOR_LAGGED: Final[str] = "monitor_lagged"
"""The check of the recorded trades is behind, so newer trades are unchecked."""

DEGRADED_NO_FRESH_PRICE: Final[str] = "no_fresh_price"
"""A held position has no price recent enough for its stop."""

DEGRADED_NO_MARKET_VIEW: Final[str] = "no_market_view"
"""The research agent has let its last market view expire."""

DEGRADED_POSITION_UNGUARDED: Final[str] = "position_unguarded"
"""The wallet cannot be checked while a live position is tracked."""

DEGRADED_UNOWNED_POSITION: Final[str] = "unowned_position"
"""A position is larger than the strategy's recorded fills explain."""

DEGRADED_MISSING_CLOSED_CANDLE: Final[str] = "missing_closed_candle"
"""An expected closed candle did not reach a subscribed strategy in time."""

DEGRADED_LATE_CANDLE_ENTRY_SKIPPED: Final[str] = "late_candle_entry_skipped"
"""A live strategy skipped a new entry because the candle arrived too late."""

DEGRADED_REVIEWER_OFFLINE: Final[str] = "reviewer_offline"
"""No AI reviewer is connected."""

DEGRADED_REVIEWS_UNANSWERED: Final[str] = "reviews_unanswered"
"""An AI reviewer is connected, but a review got no answer in time."""

DEGRADED_SIGNAL_WRITE_HUNG: Final[str] = "signal_write_hung"
"""The database didn't answer in time while a strategy stored a signal."""

DEGRADED_TICK_PERSISTENCE_LOSS: Final[str] = "tick_persistence_loss"
"""The tick persistence writer dropped quote rows due to queue overflow or flush failure."""

UNPROTECTED_POSITION_CODES: Final[frozenset[str]] = frozenset(
    {
        DEGRADED_EXIT_UNSETTLED,
        DEGRADED_NO_FRESH_PRICE,
        DEGRADED_POSITION_UNGUARDED,
        DEGRADED_UNOWNED_POSITION,
    }
)
"""Codes that mean a live position may have no working stop or exit."""

RECOVERY_REPORTED_CODES: Final[frozenset[str]] = frozenset({DEGRADED_CANDLES_BEHIND})
"""Codes whose end is announced once to everybody who got the alert."""
