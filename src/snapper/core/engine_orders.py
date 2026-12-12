"""Identifiers the trading engine writes as ``strategy_id`` on its own orders."""

from typing import Final

ENGINE_BUY_ID: Final[str] = "engine-buy"
ENGINE_SELL_ID: Final[str] = "engine-sell"
ENGINE_STOP_ID: Final[str] = "engine-stop"

ENGINE_ORDER_IDS: Final[frozenset[str]] = frozenset({ENGINE_BUY_ID, ENGINE_SELL_ID, ENGINE_STOP_ID})
"""Every identifier of a strategy or engine-stop order.

Manual and plan orders carry other identifiers.
"""
