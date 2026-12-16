"""Identifiers the trading engine writes as ``strategy_id`` on its own orders."""

from typing import Final

ENGINE_BUY_ID: Final[str] = "engine-buy"
ENGINE_SELL_ID: Final[str] = "engine-sell"

ENGINE_ORDER_IDS: Final[frozenset[str]] = frozenset({ENGINE_BUY_ID, ENGINE_SELL_ID})
"""Every identifier of a strategy order the engine places.

Manual and plan orders carry other identifiers.
"""
