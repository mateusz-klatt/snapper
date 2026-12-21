"""Validation and trusted sizing policy for live strategy orders."""

from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
from math import isfinite
from typing import Annotated

from pydantic import BeforeValidator

from snapper.core.ids import is_uuid7
from snapper.core.types import ExchangeEnum
from snapper.core.types import OrderExchange


def positive_order_cap(value: object) -> int | float:
    """Validate a positive finite JSON number without coercing its precision.

    Args:
        value: Raw cap from a strategy configuration.

    Returns:
        The validated numeric value.
    """
    if type(value) is int and value > 0:
        return value
    if type(value) is float and isfinite(value) and value > 0:
        return value
    raise ValueError("max_order_base_qty must be a positive finite number")


def positive_order_base_qty(value: object) -> int | float:
    """Validate a positive finite JSON number for order_base_qty.

    Args:
        value: Raw base order quantity from a strategy configuration.

    Returns:
        The validated numeric value.
    """
    if type(value) is int and value > 0:
        return value
    if type(value) is float and isfinite(value) and value > 0:
        return value
    raise ValueError("order_base_qty must be a positive finite number")


def parse_positive_decimal(value: object) -> Decimal | None:
    """Parse a positive finite Decimal without coercing booleans or strings.

    Args:
        value: Candidate numeric or Decimal operand.

    Returns:
        Exact positive finite Decimal, or None when invalid.
    """
    if isinstance(value, bool):
        return None
    if isinstance(value, Decimal):
        return value if value.is_finite() and value > 0 else None
    if isinstance(value, int):
        return Decimal(value) if value > 0 else None
    if isinstance(value, float):
        if not isfinite(value) or value <= 0:
            return None
        return Decimal(str(value))
    return None


OrderBaseQuantityCap = Annotated[int | float, BeforeValidator(positive_order_cap)]
OrderBaseQuantity = Annotated[int | float, BeforeValidator(positive_order_base_qty)]


def validate_strategy_order_cap(exchange: OrderExchange, value: object) -> None:
    """Require a cap for every live strategy and validate any supplied cap.

    Args:
        exchange: Strategy execution venue.
        value: Configured order cap, if supplied.
    """
    if value is not None or exchange != ExchangeEnum.PAPER:
        positive_order_cap(value)


def resolve_configured_order_base_qty(
    order_base_qty: object,
    params: Mapping[str, object] | None,
    max_order_base_qty: object,
) -> Decimal | None:
    """Validate and resolve order_base_qty against nested params and max_order_base_qty.

    Args:
        order_base_qty: Top-level strategy order_base_qty, if supplied.
        params: Nested strategy parameter mapping, if supplied.
        max_order_base_qty: Configured maximum base quantity cap, if supplied.

    Returns:
        Exact resolved Decimal quantity, or None when neither location supplies it.
    """
    top = (
        Decimal(str(positive_order_base_qty(order_base_qty)))
        if order_base_qty is not None
        else None
    )
    nested: Decimal | None = None
    if params is not None and "order_base_qty" in params:
        nested = Decimal(str(positive_order_base_qty(params["order_base_qty"])))
    if top is not None and nested is not None and top != nested:
        raise ValueError("order_base_qty conflicts with params.order_base_qty")
    resolved = top if top is not None else nested
    if resolved is not None and max_order_base_qty is not None:
        cap = Decimal(str(positive_order_cap(max_order_base_qty)))
        if resolved > cap:
            raise ValueError("order_base_qty must not exceed max_order_base_qty")
    return resolved


@dataclass(frozen=True, slots=True)
class CloseInventoryOwner:
    """Configured owner of capped inventory, identified by entry reviews or stored signals."""

    strategy_public_id: str | None
    strategy_name: str | None

    def __post_init__(self) -> None:
        """Reject ambiguous or malformed identities before reserving or loading a sale."""
        if self.strategy_public_id is not None:
            if self.strategy_name is not None or not is_uuid7(self.strategy_public_id):
                raise ValueError("Invalid reviewed inventory owner")
        elif not self.strategy_name or not self.strategy_name.strip():
            raise ValueError("Invalid signal inventory owner")


@dataclass(frozen=True)
class LiveStrategyOrderPolicy:
    """Identity and exact quantity limits resolved from an enabled strategy."""

    strategy_name: str
    wallet_public_id: str
    operator_public_id: str
    max_order_base_qty: Decimal
    registry_name: str = ""
    order_base_qty: Decimal | None = None
    close_inventory_owner: CloseInventoryOwner | None = None
    """Verified inventory owner whose booked fills must still cover this capped close."""
