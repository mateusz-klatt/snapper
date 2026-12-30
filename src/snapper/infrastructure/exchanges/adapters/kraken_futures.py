"""Kraken Futures data format adapter functions.

This module provides functions for parsing Kraken Futures WebSocket and
REST messages into internal Snapper data structures. It handles:

- Ticker updates (bid/ask/last/mark price, funding rate, open interest)
- Trade execution events
- Instrument/product specifications
- Private fill events (authenticated ``fills`` WS channel)
- Private order status updates (authenticated ``open_orders`` WS channel)

All parsing functions validate data using Pydantic schemas before
converting to internal contract types. Symbol conversion from Kraken
Futures format to native format is handled automatically.

Each ``_list`` function catches per-item errors so that a single
unparseable item does not discard the entire batch.
"""

import math
from collections.abc import Callable
from datetime import datetime
from decimal import Decimal
from sys import float_info
from typing import Any

from loguru import logger

from snapper.infrastructure.exchanges.adapters.kraken_timestamps import normalize_kraken_timestamp
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import ExecType
from snapper.infrastructure.exchanges.contracts import ExecutionFeeBreakdown
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from snapper.infrastructure.exchanges.contracts import InstrumentPairDescriptor
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.contracts import TickerUpdate
from snapper.infrastructure.exchanges.contracts import TradeUpdate
from snapper.infrastructure.exchanges.contracts import observed_quote_size
from snapper.infrastructure.exchanges.schemas.kraken_futures import KrakenFuturesFillSchema
from snapper.infrastructure.exchanges.schemas.kraken_futures import KrakenFuturesInstrumentSchema
from snapper.infrastructure.exchanges.schemas.kraken_futures import KrakenFuturesOpenOrderSchema
from snapper.infrastructure.exchanges.schemas.kraken_futures import KrakenFuturesTickerSchema
from snapper.infrastructure.exchanges.schemas.kraken_futures import KrakenFuturesTradeSchema
from snapper.infrastructure.symbols.functions import kraken_futures_ws_to_native

_EARLIEST_QUOTE_EPOCH_MS = 946_684_800_000
_LATEST_QUOTE_EPOCH_MS = 4_102_444_800_000


def _finite_ticker_number(value: object) -> float | None:
    """Keep a finite number from an optional WebSocket ticker field."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        number = float(value)
    except OverflowError:
        return None
    return number if math.isfinite(number) else None


def _optional_ticker_timestamp(value: object) -> datetime | None:
    """Accept only integral Unix milliseconds between 2000 and 2100.

    Kraken's example gives the next settlement as an absolute epoch time.
    The bounds keep seconds and short relative durations out of the quote data.
    """
    number = _finite_ticker_number(value)
    if (
        number is None
        or not _EARLIEST_QUOTE_EPOCH_MS <= number < _LATEST_QUOTE_EPOCH_MS
        or not number.is_integer()
    ):
        return None
    return normalize_kraken_timestamp(int(number))


def parse_kraken_futures_ticker(
    data: dict[str, Any], *, capture_quote: bool = False
) -> TickerUpdate:
    """Parse a Kraken Futures ticker message into TickerUpdate.

    Args:
        data: Raw ticker data dictionary from Kraken Futures REST or WS.
        capture_quote: Preserve optional quote and forecast fields for sampling.

    Returns:
        TickerUpdate with normalized symbol and price data.
    """
    schema = KrakenFuturesTickerSchema.model_validate(data)
    update = TickerUpdate(
        symbol=kraken_futures_ws_to_native(schema.symbol),
        bid=schema.bid if schema.bid is not None else 0.0,
        bid_qty=schema.bid_size if schema.bid_size is not None else 0.0,
        ask=schema.ask if schema.ask is not None else 0.0,
        ask_qty=schema.ask_size if schema.ask_size is not None else 0.0,
        last=schema.last if schema.last is not None else 0.0,
        volume=schema.vol24h if schema.vol24h is not None else 0.0,
        vwap=0.0,
        low=schema.low24h if schema.low24h is not None else 0.0,
        high=schema.high24h if schema.high24h is not None else 0.0,
        change=schema.change24h if schema.change24h is not None else 0.0,
        change_pct=0.0,
    )
    if capture_quote and data.get("feed") in ("ticker", "ticker_lite"):
        update.quote_venue_timestamp = _optional_ticker_timestamp(data.get("time"))
        update.quote_invalid_venue_time = "time" in data and update.quote_venue_timestamp is None
        update.predicted_relative_funding = _finite_ticker_number(
            data.get("relative_funding_rate_prediction")
        )
        update.next_funding_at = _optional_ticker_timestamp(data.get("next_funding_rate_time"))
        update.quote_invalid_funding_time = (
            "next_funding_rate_time" in data and update.next_funding_at is None
        )
        update.quote_book_present = any(
            key in data for key in ("bid", "ask", "bid_size", "ask_size")
        )
        update.quote_bid_size = observed_quote_size(schema.bid_size)
        update.quote_ask_size = observed_quote_size(schema.ask_size)
    return update


def parse_kraken_futures_ticker_list(data: list[dict[str, Any]]) -> list[TickerUpdate]:
    """Parse a list of Kraken Futures ticker messages.

    Skips individual items that fail to parse so that one bad item
    does not discard the entire batch.

    Args:
        data: List of raw ticker data dictionaries.

    Returns:
        List of successfully parsed TickerUpdate objects.
    """
    results: list[TickerUpdate] = []
    for item in data:
        try:
            results.append(parse_kraken_futures_ticker(item))
        except (ValueError, KeyError) as exc:
            symbol = item.get("symbol", "?") if isinstance(item, dict) else "?"
            logger.warning(f"Skipping unparseable futures ticker (symbol={symbol}): {exc}")
    return results


def parse_kraken_futures_trade(data: dict[str, Any]) -> TradeUpdate:
    """Parse a Kraken Futures trade message into TradeUpdate.

    Accepts both REST format (ISO 8601 time string) and WS format
    (integer millisecond timestamp).

    Args:
        data: Raw trade data dictionary from Kraken Futures REST or WS.

    Returns:
        TradeUpdate with normalized symbol and trade data.
    """
    schema = KrakenFuturesTradeSchema.model_validate(data)
    ts = normalize_kraken_timestamp(schema.time)
    product_id = data.get("product_id") or data.get("symbol") or ""
    if not product_id:
        raise ValueError("Trade missing both product_id and symbol")
    return TradeUpdate(
        symbol=kraken_futures_ws_to_native(product_id),
        side=schema.side,
        quantity=schema.size,
        price=schema.price,
        ord_type="fill",
        timestamp=ts,
        trade_id=(
            schema.uid
            if schema.uid is not None
            else (
                f"kraken-futures:trade_id:{schema.trade_id}"
                if schema.trade_id is not None
                else None
            )
        ),
    )


def parse_kraken_futures_trade_list(data: list[dict[str, Any]]) -> list[TradeUpdate]:
    """Parse a list of Kraken Futures trade messages.

    Skips individual items that fail to parse so that one bad item
    does not discard the entire batch.

    Args:
        data: List of raw trade data dictionaries.

    Returns:
        List of successfully parsed TradeUpdate objects.
    """
    results: list[TradeUpdate] = []
    for item in data:
        try:
            results.append(parse_kraken_futures_trade(item))
        except (ValueError, KeyError) as exc:
            uid = item.get("uid", "?") if isinstance(item, dict) else "?"
            logger.warning(f"Skipping unparseable futures trade (uid={uid}): {exc}")
    return results


def parse_kraken_futures_instrument(data: dict[str, Any]) -> InstrumentPairDescriptor:
    """Parse a Kraken Futures instrument into InstrumentPairDescriptor.

    Args:
        data: Raw instrument data dictionary from Kraken Futures REST API.

    Returns:
        InstrumentPairDescriptor with product specifications.

    Raises:
        ValueError: If quantity precision is absent or cannot be represented safely.
    """
    schema = KrakenFuturesInstrumentSchema.model_validate(data)
    qty_precision, qty_step = _quantity_precision_and_step(schema.contract_value_trade_precision)
    initial_margin = schema.margin_levels[0].initial_margin if schema.margin_levels else None
    return InstrumentPairDescriptor(
        symbol=schema.symbol,
        base=schema.base or "",
        quote=schema.quote or "",
        status=schema.market_status,
        qty_precision=qty_precision,
        qty_increment=qty_step,
        qty_min=qty_step,
        price_precision=_tick_size_to_precision(schema.tick_size),
        price_increment=schema.tick_size,
        cost_precision=2,
        cost_min=0.0,
        marginable=bool(schema.margin_levels),
        has_index=schema.underlying is not None,
        margin_initial=initial_margin,
        tick_size=schema.tick_size,
    )


def _quantity_precision_and_step(precision: int | None) -> tuple[int, float]:
    """Resolve the signed venue quantity precision without using its multiplier.

    Kraken defines precision ``2`` as a ``0.01`` quantity increment and
    precision ``-3`` as a ``1000`` increment. Snapper stores a non-negative
    decimal count separately from that step. Restrict exponents to the
    finite decimal range of the float descriptor and storage boundary.

    Args:
        precision: Signed contract quantity precision from the venue catalog.

    Returns:
        Non-negative quantity decimal count and positive minimum quantity step.

    Raises:
        ValueError: If precision is missing or exceeds the finite float range.
    """
    if precision is None or abs(precision) > float_info.max_10_exp:
        raise ValueError("Kraken Futures quantity precision is missing or out of range")
    return max(precision, 0), float(Decimal(1).scaleb(-precision))


def parse_kraken_futures_instrument_list(
    data: list[dict[str, Any]],
) -> list[InstrumentPairDescriptor]:
    """Parse a list of Kraken Futures instruments.

    Skips individual items that fail to parse so that one bad item
    does not discard the entire batch.

    Args:
        data: List of raw instrument data dictionaries.

    Returns:
        List of successfully parsed InstrumentPairDescriptor objects.
    """
    results: list[InstrumentPairDescriptor] = []
    for item in data:
        try:
            results.append(parse_kraken_futures_instrument(item))
        except (ValueError, KeyError) as exc:
            symbol = item.get("symbol", "?") if isinstance(item, dict) else "?"
            logger.warning(f"Skipping unparseable futures instrument (symbol={symbol}): {exc}")
    return results


def _tick_size_to_precision(tick_size: float) -> int:
    """Convert tick size to decimal precision.

    Uses Decimal for exact representation to avoid float formatting
    artifacts (e.g., 0.1 → 0.10000000000000001).

    Args:
        tick_size: Minimum price increment (e.g., 0.5, 0.05, 1.0).

    Returns:
        Number of decimal places (e.g., 0.5 -> 1, 0.05 -> 2, 1.0 -> 0).
    """
    d = Decimal(str(tick_size)).normalize()
    exp = d.as_tuple().exponent
    return max(0, -int(exp))


_SIDE_MAP: dict[str, OrderSideEnum] = {"buy": OrderSideEnum.BUY, "sell": OrderSideEnum.SELL}
_STATUS_MAP: dict[str, ExchangeOrderStatusEnum] = {
    "placed": ExchangeOrderStatusEnum.OPEN,
    "partiallyFilled": ExchangeOrderStatusEnum.OPEN,
    "filled": ExchangeOrderStatusEnum.CLOSED,
    "cancelled": ExchangeOrderStatusEnum.CANCELED,
    "canceled": ExchangeOrderStatusEnum.CANCELED,
    "untouched": ExchangeOrderStatusEnum.OPEN,
    "ENTERED_BOOK": ExchangeOrderStatusEnum.OPEN,
    "PARTIALLY_FILLED": ExchangeOrderStatusEnum.OPEN,
    "FULLY_EXECUTED": ExchangeOrderStatusEnum.CLOSED,
    "CANCELLED": ExchangeOrderStatusEnum.CANCELED,
    "CANCELED": ExchangeOrderStatusEnum.CANCELED,
}
_ORDER_TYPE_MAP: dict[str, ExchangeOrderTypeEnum] = {
    "lmt": ExchangeOrderTypeEnum.LIMIT,
    "post": ExchangeOrderTypeEnum.LIMIT,
    "ioc": ExchangeOrderTypeEnum.LIMIT,
    "mkt": ExchangeOrderTypeEnum.MARKET,
    "stp": ExchangeOrderTypeEnum.STOP_LOSS,
    "take_profit": ExchangeOrderTypeEnum.TAKE_PROFIT,
    "trailing_stop": ExchangeOrderTypeEnum.TRAILING_STOP,
}


_DIRECTION_MAP: dict[int, OrderSideEnum] = {0: OrderSideEnum.BUY, 1: OrderSideEnum.SELL}
_WS_ORDER_TYPE_MAP: dict[str, ExchangeOrderTypeEnum] = {
    "limit": ExchangeOrderTypeEnum.LIMIT,
    "stop": ExchangeOrderTypeEnum.STOP_LOSS,
    "take_profit": ExchangeOrderTypeEnum.TAKE_PROFIT,
}


def parse_kraken_futures_fill(
    data: dict[str, Any],
    symbol_mapper: Callable[[str], str],
) -> ExecutionUpdate:
    """Parse a Kraken Futures WS fill event to ExecutionUpdate.

    The WS payload uses ``instrument`` (not ``symbol``), ``buy: bool``
    (not ``side``), ``qty`` (not ``size``), and ``time: int`` (ms epoch).

    Args:
        data: Raw fill data dictionary from the ``fills``/``fills_snapshot`` WS channel.
        symbol_mapper: Function to convert Kraken instrument to native format.

    Returns:
        ExecutionUpdate with fill details.
    """
    schema = KrakenFuturesFillSchema.model_validate(data)
    native_symbol = symbol_mapper(schema.instrument)
    ts = normalize_kraken_timestamp(schema.time)
    side = OrderSideEnum.BUY if schema.buy else OrderSideEnum.SELL
    order_type = _ORDER_TYPE_MAP.get(schema.order_type or "", ExchangeOrderTypeEnum.LIMIT)
    fee_currency = schema.fee_currency
    fee_usd: float | None = schema.fee_paid if fee_currency == "USD" else None
    fees: list[ExecutionFeeBreakdown] | None = None
    if schema.fee_paid is not None and fee_currency and fee_currency != "USD":
        fees = [
            ExecutionFeeBreakdown(
                asset=fee_currency,
                quantity=schema.fee_paid,
                quantity_decimal=_raw_fill_decimal(data.get("fee_paid")),
            )
        ]
    return ExecutionUpdate(
        order_id=schema.order_id,
        exec_type="trade",
        symbol=native_symbol,
        side=side,
        order_type=order_type,
        order_status=ExchangeOrderStatusEnum.OPEN,
        timestamp=ts,
        last_qty=schema.qty,
        last_price=schema.price,
        exec_id=schema.fill_id,
        cl_ord_id=schema.cli_ord_id,
        fee_usd_equiv=fee_usd,
        last_qty_decimal=_raw_fill_decimal(data.get("qty")),
        last_price_decimal=_raw_fill_decimal(data.get("price")),
        fee_usd_equiv_decimal=(
            _raw_fill_decimal(data.get("fee_paid")) if fee_currency == "USD" else None
        ),
        fees=fees,
    )


def _raw_fill_decimal(value: object) -> str | None:
    """Retain exact SDK operands while leaving float precision and missing currency unproven."""
    if isinstance(value, bool):
        return None
    return str(value) if isinstance(value, str | Decimal | int) else None


def parse_kraken_futures_order_status(
    data: dict[str, Any],
    symbol_mapper: Callable[[str], str],
) -> ExecutionUpdate:
    """Parse a Kraken Futures WS open_orders event to ExecutionUpdate.

    The WS payload uses ``instrument`` (not ``symbol``), ``direction: int``
    (0=buy, 1=sell), ``type`` (not ``orderType``), and ``time: int`` (ms epoch).

    Args:
        data: Raw order data from ``open_orders``/``open_orders_snapshot`` WS channel.
        symbol_mapper: Function to convert Kraken instrument to native format.

    Returns:
        ExecutionUpdate with order status details.
    """
    schema = KrakenFuturesOpenOrderSchema.model_validate(data)
    native_symbol = symbol_mapper(schema.instrument)
    ts_ms = schema.last_update_time if schema.last_update_time is not None else schema.time
    ts = normalize_kraken_timestamp(ts_ms)
    is_fully_filled = schema.filled >= schema.qty and schema.qty > 0
    status = ExchangeOrderStatusEnum.CLOSED if is_fully_filled else ExchangeOrderStatusEnum.OPEN
    exec_type: ExecType = "status"
    return ExecutionUpdate(
        order_id=schema.order_id,
        exec_type=exec_type,
        symbol=native_symbol,
        side=_DIRECTION_MAP.get(schema.direction, OrderSideEnum.BUY),
        order_type=_WS_ORDER_TYPE_MAP.get(schema.type, ExchangeOrderTypeEnum.LIMIT),
        order_status=status,
        timestamp=ts,
        cum_qty=schema.filled,
        order_qty=schema.qty,
        limit_price=schema.limit_price if schema.limit_price else None,
        cl_ord_id=schema.cli_ord_id,
    )
