"""Project qualified inventory into read-only consumers without inventing command authority.

Original inventory remains independently retained with exact decimal operands.
The legacy account presentation can represent only positions whose additional
required mark and funding operands are actually present. Recovery observations
never authorize adoption, financial correction or a terminal order decision.
"""

import json
import math
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Literal
from typing import cast

from snapper.application.trade.futures_open_inventory import FuturesOpenOrdersSnapshot
from snapper.application.trade.futures_open_inventory import FuturesOpenPosition
from snapper.application.trade.futures_open_inventory import FuturesOpenPositionsSnapshot
from snapper.application.trade.futures_open_inventory import parse_futures_open_positions
from snapper.core.json_types import JsonObject
from snapper.core.numeric import is_positive_finite
from snapper.data.repository_types import OrderRow
from snapper.infrastructure.exchanges.execution_wire_receipts import (
    decode_private_execution_receipt,
)
from snapper.infrastructure.symbols.functions import kraken_futures_ws_to_native


@dataclass(frozen=True)
class FuturesInventoryRecoveryObservation:
    """Keep original durable order identity and explicit inventory knowledge while parked.

    Neither an observed venue order nor its absence supplies the original
    selected submission context needed by financial recovery. These values are
    deliberately separate from ``PendingOrderState`` and never create a request.
    """

    order_public_id: str
    client_order_id: str | None
    venue_order_id: str | None
    presence: Literal["unavailable", "present", "absent"]
    reason: str


def observe_futures_recovery_order(
    order: OrderRow,
    inventory: FuturesOpenOrdersSnapshot | None,
    unavailable_reason: str,
) -> FuturesInventoryRecoveryObservation:
    """Park an actual durable order without interpreting unavailable inventory as absence.

    Args:
        order: Original row from the wallet-fenced active-order recovery query.
        inventory: Qualified complete observation, or no qualified observation.
        unavailable_reason: Fixed availability code from the actual current reader.

    Returns:
        Original identities and observed presence, with no fabricated admission or request.
    """
    venue_id = order.get("exchange_order_id")
    if inventory is None:
        presence: Literal["unavailable", "present", "absent"] = "unavailable"
        reason = unavailable_reason
    elif not venue_id:
        presence = "unavailable"
        reason = "venue_order_identity_unavailable"
    else:
        present = any(entry.venue_order_id == venue_id for entry in inventory.orders)
        presence = "present" if present else "absent"
        reason = "original_submission_context_unavailable"
    return FuturesInventoryRecoveryObservation(
        order_public_id=order["public_id"],
        client_order_id=order.get("client_order_id"),
        venue_order_id=venue_id,
        presence=presence,
        reason=reason,
    )


class FuturesInventoryPresentationError(ValueError):
    """Value error annotated with the failing position presentation stage."""

    def __init__(self, stage: str, message: str) -> None:
        """Store both the diagnostic stage name and legacy message code.

        Args:
            stage: Pipeline stage where presentation failed.
            message: Stable error code matching legacy display errors.
        """
        super().__init__(message)
        self.stage = stage


def _display_number(value: object) -> float:
    """Convert an original finite numeric operand only at the legacy display boundary."""
    if isinstance(value, bool) or not isinstance(value, int | Decimal):
        raise FuturesInventoryPresentationError(
            "numeric_conversion", "futures_inventory_display_numeric_unavailable"
        )
    exact = Decimal(value)
    displayed = float(exact)
    if not math.isfinite(displayed) or (exact and displayed == 0):
        raise FuturesInventoryPresentationError(
            "numeric_conversion", "futures_inventory_display_numeric_unrepresentable"
        )
    return displayed


def _optional_display_number(value: object) -> float | None:
    """Convert an optional numeric operand at the display boundary, keeping ``None``."""
    if value is None:
        return None
    return _display_number(value)


def _resolve_native_position_symbol(wire_symbol: str) -> str:
    """Translate a Kraken Futures wire symbol to native, flagging alias stage errors."""
    try:
        return kraken_futures_ws_to_native(wire_symbol.upper())
    except ValueError as exc:
        raise FuturesInventoryPresentationError("symbol_alias", str(exc)) from exc


def _resolve_mark_price(
    native_symbol: str,
    original: Mapping[str, object],
    observed_at: datetime,
    fallback_marks: Mapping[str, tuple[float, datetime]] | None,
) -> tuple[float | None, str | None, datetime | None]:
    """Resolve mark price, source, and timestamp from venue payload first, else ticker."""
    venue_mark = _optional_display_number(original.get("markPrice"))
    if venue_mark is not None:
        return venue_mark, "venue", observed_at
    if fallback_marks is not None:
        ticker_entry = fallback_marks.get(native_symbol)
        if ticker_entry is not None and is_positive_finite(ticker_entry[0]):
            return float(ticker_entry[0]), "futures_ticker", ticker_entry[1]
    return None, None, None


def _position_presentation(
    position: FuturesOpenPosition,
    original: Mapping[str, object],
    observed_at: datetime,
    fallback_marks: Mapping[str, tuple[float, datetime]] | None = None,
) -> JsonObject:
    """Project one open position with optional venue or fresh-ticker mark price."""
    if position.side not in ("long", "short"):
        raise FuturesInventoryPresentationError(
            "side_validation", "futures_inventory_display_side_unavailable"
        )
    native_symbol = _resolve_native_position_symbol(position.wire_symbol)
    mark_price, mark_source, mark_as_of = _resolve_mark_price(
        native_symbol, original, observed_at, fallback_marks
    )
    return {
        "symbol": native_symbol,
        "side": "buy" if position.side == "long" else "sell",
        "size": _display_number(position.size),
        "entry_price": _display_number(position.average_entry_price),
        "mark_price": mark_price,
        "mark_source": mark_source,
        "mark_as_of": mark_as_of.isoformat() if mark_as_of is not None else None,
        "unrealized_pnl": _display_number(position.unrealized_pnl),
        "unrealized_funding": _optional_display_number(position.unrealized_funding),
        "timestamp": observed_at.isoformat(),
    }


def serialize_futures_inventory_positions(
    inventory: FuturesOpenPositionsSnapshot,
    original_entity: bytes,
    observed_at: datetime,
    *,
    fallback_marks: Mapping[str, tuple[float, datetime]] | None = None,
) -> str:
    """Project one qualified original position response into the narrower legacy display.

    Args:
        inventory: Actual current reader's fully parsed original inventory observation.
        original_entity: The same qualified retained entity, never a fresh unretained SDK response.
        observed_at: Original source observation instant, without renewing the source age.
        fallback_marks: Optional fresh native ``(price, timestamp)`` pairs keyed by symbol.

    Returns:
        A complete legacy presentation, including an honestly observed empty array.

    Raises:
        ValueError: If original bytes differ or a required display operand cannot be represented.
    """
    if parse_futures_open_positions(original_entity) != inventory:
        raise FuturesInventoryPresentationError(
            "source_mismatch", "futures_inventory_display_source_mismatch"
        )
    originals = cast(
        list[dict[str, object]], decode_private_execution_receipt(original_entity)["openPositions"]
    )
    return json.dumps(
        [
            _position_presentation(position, original, observed_at, fallback_marks)
            for position, original in zip(inventory.positions, originals, strict=True)
        ],
        allow_nan=False,
    )
