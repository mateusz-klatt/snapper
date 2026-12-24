"""Fail-closed EUR notional admission for already-sized live order terms."""

import asyncio
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import ROUND_CEILING
from decimal import Context
from decimal import Decimal
from decimal import localcontext

from loguru import logger

from snapper.application.pricing.usd_converter import _contract_model
from snapper.application.pricing.usd_converter import _parse_positive_decimal
from snapper.core.candle_price import candle_mark
from snapper.core.candle_price import mark_is_stale
from snapper.core.contract_valuation import quote_notional
from snapper.core.live_order_risk import LIVE_CAPS_ROW_REQUIRED
from snapper.core.live_order_risk import LIVE_MARKET_ORDER_NOTIONAL_BUFFER
from snapper.core.live_order_risk import LIVE_MAX_ORDER_NOTIONAL_EUR
from snapper.core.live_order_risk import LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
from snapper.core.live_order_risk import parse_live_risk_setting
from snapper.core.types import ExchangeEnum
from snapper.data.repository import Repository
from snapper.data.repository_types import UsdFxCandleCandidateRow
from snapper.data.repository_types import UserTradingCapsRow
from snapper.infrastructure.security.encryption import decrypt_if_encrypted

_ADMISSION_TIMEOUT_SECONDS = 5
_UPPER_BOUND_CONTEXT = Context(prec=50, rounding=ROUND_CEILING)
_LOT_CONTEXT = Context(prec=650)


@dataclass(frozen=True)
class LiveOrderTerms:
    """Order terms after producer sizing, in the venue's executable quantity unit."""

    exchange: str
    instrument_public_id: str | None
    order_type: str | None
    quantity: float | Decimal | None
    price: float | Decimal | None
    side: str | None = None


class LiveMarkUnavailableError(ValueError):
    """Market or FX candle evidence cannot prove a current EUR upper bound."""


class LiveSubmitRefusalError(Exception):
    """Stable reason for a live submit with failed or insufficient admission proof."""

    def __init__(self, reason: str, detail: str = "") -> None:
        """Retain the reason and optional human detail for failure reporting."""
        self.refusal_reason = reason
        self.detail = detail
        super().__init__(f"{reason}: {detail}" if detail else reason)


def require_live_submit_caps(caps: UserTradingCapsRow | None) -> None:
    """Require a principal's active row to configure at least one submit cap.

    Args:
        caps: The active row for the submitting principal, if present.
    """
    if caps is None or (
        not caps["max_order_quantity_per_instrument"]
        and caps["max_open_orders"] is None
        and caps["max_daily_notional_usd"] is None
    ):
        raise LiveSubmitRefusalError(LIVE_CAPS_ROW_REQUIRED)


async def require_live_order_notional(
    repository: Repository, terms: LiveOrderTerms
) -> Decimal | None:
    """Admit an order only when its fresh EUR upper bound fits the configured cap.

    Args:
        repository: Current settings, instrument catalog and candle evidence.
        terms: Executable order terms and their resolved venue.

    Returns:
        The proved EUR upper bound, or no bound for paper orders.
    """
    if terms.exchange == ExchangeEnum.PAPER:
        return None
    try:
        async with asyncio.timeout(_ADMISSION_TIMEOUT_SECONDS):
            cap = await _setting(repository, LIVE_MAX_ORDER_NOTIONAL_EUR)
            notional = await current_live_notional_eur(repository, terms)
    except Exception as exc:
        logger.warning(
            "Live notional unproven for {} on {}: {} {}",
            terms.instrument_public_id,
            terms.exchange,
            type(exc).__name__,
            exc,
        )
        raise LiveSubmitRefusalError(LIVE_ORDER_NOTIONAL_CAP_EXCEEDED) from exc
    if notional > cap:
        logger.warning("Live EUR notional {} exceeds configured cap {}", notional, cap)
        raise LiveSubmitRefusalError(LIVE_ORDER_NOTIONAL_CAP_EXCEEDED)
    return notional


async def executable_live_quantity(repository: Repository, terms: LiveOrderTerms) -> Decimal:
    """Round a manual or plan quantity down to whole executable venue lots.

    Args:
        repository: Current instrument specification reader.
        terms: Order containing the unresolved quantity and venue identity.

    Returns:
        The lot-sized quantity after verifying its durable float round trip.
    """
    try:
        async with asyncio.timeout(_ADMISSION_TIMEOUT_SECONDS):
            quantity = _parse_positive_decimal(terms.quantity)
            if quantity is None or not terms.instrument_public_id:
                raise ValueError("Missing executable quantity or instrument identity")
            spec = await repository.get_instrument_spec(terms.instrument_public_id, as_of=None)
            lot = _parse_positive_decimal(spec["lot_size"]) if spec is not None else None
            if lot is None:
                raise ValueError("Live lot size unavailable")
            with localcontext(_LOT_CONTEXT):
                rounded = (quantity // lot) * lot
            if rounded <= 0 or Decimal(str(float(rounded))) != rounded:
                raise ValueError("Rounded live quantity cannot be serialized exactly")
    except Exception as exc:
        raise LiveSubmitRefusalError(LIVE_ORDER_NOTIONAL_CAP_EXCEEDED) from exc
    return rounded


async def _setting(repository: Repository, key: str) -> Decimal:
    """Read the active setting without a cache or a binary-float conversion."""
    row = await repository.get_active_setting_value(key)
    if row is None:
        raise ValueError(f"Missing risk setting {key}")
    return parse_live_risk_setting(key, decrypt_if_encrypted(*row))


async def current_live_notional_eur(
    repository: Repository, terms: LiveOrderTerms, *, covered_limit_exit: bool = False
) -> Decimal:
    """Resolve execution identity and price the order without enforcing the per-order cap.

    Args:
        repository: Current market and instrument evidence.
        terms: Executable order terms known at admission or retained in a reservation.
        covered_limit_exit: Permit an aged mark only for the reservation of an
            audited, fully covered limit sale. FX must still be fresh.

    Returns:
        The EUR upper bound using current FX and applicable market marks.
    """
    quantity = _parse_positive_decimal(terms.quantity)
    instrument_id = terms.instrument_public_id
    if quantity is None or not instrument_id:
        raise ValueError("Missing executable quantity or instrument identity")
    metadata = await repository.get_active_instrument_valuation_metadata(instrument_id)
    if metadata is None or metadata["exchange"] != terms.exchange:
        raise ValueError("Instrument evidence does not match the execution venue")
    currency = metadata["quote"]
    if currency not in {"EUR", "USD"}:
        raise ValueError(f"Unsupported quote currency {currency}")
    fx_rows = (
        await repository.get_active_usd_fx_candle_candidates("EUR") if currency == "USD" else []
    )
    price, buffer = await _order_price(repository, terms, instrument_id, covered_limit_exit)
    now = datetime.now(UTC)
    with localcontext(_UPPER_BOUND_CONTEXT):
        model = _contract_model(metadata, now, instrument_id)
        quote = quantity * price if model is None else quote_notional(model, quantity, price)
        upper_bound = quote * (1 + buffer)
        return _usd_to_eur(upper_bound, fx_rows, now) if currency == "USD" else upper_bound


async def _order_price(
    repository: Repository, terms: LiveOrderTerms, instrument_id: str, covered_limit_exit: bool
) -> tuple[Decimal, Decimal]:
    """Use the executable limit, or the latest fresh mark and configured buffer."""
    if terms.order_type == "limit":
        limit = _parse_positive_decimal(terms.price)
        if limit is None or terms.side not in {"buy", "sell"}:
            raise ValueError("Limit order lacks a positive executable price or valid side")
        if terms.side == "buy":
            return limit, Decimal(0)
        buffer = await _setting(repository, LIVE_MARKET_ORDER_NOTIONAL_BUFFER)
        mark = await _mark(repository, instrument_id, allow_stale=covered_limit_exit)
        with localcontext(_UPPER_BOUND_CONTEXT):
            return max(limit, mark * (1 + buffer)), Decimal(0)
    if terms.order_type != "market":
        raise ValueError(f"Order type {terms.order_type} has no supported notional bound")
    buffer = await _setting(repository, LIVE_MARKET_ORDER_NOTIONAL_BUFFER)
    return await _mark(repository, instrument_id), buffer


async def marked_kraken_notional(
    repository: Repository, instrument_id: str, quantity: Decimal
) -> Decimal:
    """Value gross Kraken spot base units at a fresh mark and fresh EUR FX.

    Args:
        repository: Current market and instrument evidence.
        instrument_id: Exact Kraken instrument for the base quantity.
        quantity: Gross positive position size in base units.

    Returns:
        Gross marked position notional in EUR.
    """
    mark = await _mark(repository, instrument_id)
    return await current_live_notional_eur(
        repository,
        LiveOrderTerms(ExchangeEnum.KRAKEN, instrument_id, "limit", quantity, mark, "buy"),
    )


async def marked_usd_cash_eur(repository: Repository, quantity: Decimal) -> Decimal:
    """Value USD cash with the same fresh direct or inverse EUR FX as live orders.

    Args:
        repository: Current FX candle evidence.
        quantity: Gross cash balance in USD.

    Returns:
        The balance valued in EUR.
    """
    rows = await repository.get_active_usd_fx_candle_candidates("EUR")
    with localcontext(_UPPER_BOUND_CONTEXT):
        return _usd_to_eur(quantity, rows, datetime.now(UTC))


async def _mark(
    repository: Repository, instrument_id: str, *, allow_stale: bool = False
) -> Decimal:
    """Load the latest valid close, requiring freshness for exposure decisions."""
    candle = await repository.get_active_latest_1m_candle_price(instrument_id)
    now = datetime.now(UTC)
    if candle is None:
        raise LiveMarkUnavailableError("Market order lacks a mark")
    return _validated_close(candle["close"], candle["open_at"], now, allow_stale=allow_stale)


def _validated_close(
    close: float | None, open_at: datetime, now: datetime, *, allow_stale: bool = False
) -> Decimal:
    """Require a positive close with a non-future timestamp and enforce freshness by default."""
    mark = candle_mark(close, open_at, now)
    if mark is None or (not allow_stale and mark_is_stale(mark[1], now)):
        raise LiveMarkUnavailableError("Candle evidence is absent, invalid or stale")
    return Decimal(str(mark[0]))


def _usd_to_eur(amount: Decimal, rows: list[UsdFxCandleCandidateRow], now: datetime) -> Decimal:
    """Use the largest fresh EUR conversion without rounding an intermediate reciprocal."""
    converted: list[Decimal] = []
    for row in rows:
        pair = row["base"], row["quote"]
        if pair not in {("USD", "EUR"), ("EUR", "USD")}:
            continue
        try:
            close = _validated_close(row["close"], row["open_at"], now)
        except ValueError:
            continue
        converted.append(amount * close if pair == ("USD", "EUR") else amount / close)
    if not converted:
        raise LiveMarkUnavailableError("No current USD/EUR FX evidence")
    return max(converted)
