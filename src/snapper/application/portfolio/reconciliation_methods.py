"""Type contracts for durable portfolio reconciliation classification."""

from typing import Final
from typing import Literal

type RealPortfolioReconciliationMethod = Literal[
    "futures_position",
    "spot_execution_replay",
    "margin_ledger_replay",
]
type PortfolioReconciliationMethod = Literal[
    "futures_position",
    "spot_execution_replay",
    "margin_ledger_replay",
    "unclassified",
]
type PortfolioAccountMode = Literal["live", "paper"]

MARGIN_LEDGER_REPLAY_NOT_IMPLEMENTED: Final[str] = "margin_ledger_replay_not_implemented"
"""Stored reason of every evaluation of the margin method, whose check doesn't exist yet."""
