"""Gross EUR exposure policy for a Kraken spot wallet."""

from collections.abc import Iterable
from dataclasses import dataclass
from dataclasses import field
from decimal import ROUND_CEILING
from decimal import Context
from decimal import Decimal
from decimal import localcontext
from uuid import UUID

from snapper.core.json_types import JsonObject

LIVE_WALLET_MAX_EXPOSURE_EUR = "live_wallet_max_exposure_eur"
LIVE_WALLET_EXPOSURE_CAP_EXCEEDED = "live_wallet_exposure_cap_exceeded"
LIVE_WALLET_EXPOSURE_UNVERIFIABLE = "live_wallet_exposure_unverifiable"
_EXPOSURE_CONTEXT = Context(prec=50, rounding=ROUND_CEILING)


@dataclass(frozen=True)
class WalletOrderIntent:
    """The executable material bound to one wallet reservation."""

    wallet_id: str
    client_id: str
    instrument: str
    side: str
    order_type: str
    quantity: float
    price: float | None
    leverage: int | None
    reduce_only: bool = False

    def __post_init__(self) -> None:
        """Canonicalize the wallet so UUID aliases cannot split the fence."""
        object.__setattr__(self, "wallet_id", str(UUID(self.wallet_id)))
        if not self.client_id or not self.instrument or self.side not in {"buy", "sell"}:
            raise ValueError("Invalid live wallet order identity")

    def document(self) -> JsonObject:
        """Return the immutable material checked again before the send claim.

        Returns:
            The executable terms encoded for durable retention.
        """
        return {
            "instrument": self.instrument,
            "side": self.side,
            "order_type": self.order_type,
            "quantity": str(self.quantity),
            "price": (
                str(float(self.price))
                if self.order_type == "limit" and self.price is not None
                else None
            ),
            "leverage": self.leverage,
            "reduce_only": self.reduce_only,
        }


@dataclass(frozen=True)
class WalletMarginSize:
    """Remaining long and short native units for one margin pair."""

    long: Decimal = Decimal(0)
    short: Decimal = Decimal(0)


@dataclass(frozen=True)
class WalletMarginPosition:
    """One native margin position keyed by its opening trade on Kraken."""

    order_id: str
    instrument: str
    side: str
    opened: Decimal
    closed: Decimal

    def __post_init__(self) -> None:
        """Require exact identity and a feasible opening and closing size."""
        if not self.order_id or not self.instrument or self.side not in {"buy", "sell"}:
            raise ValueError("Invalid Kraken margin position identity")
        if not self.opened or self.closed > self.opened:
            raise ValueError("Invalid Kraken margin position quantities")

    @property
    def remaining(self) -> Decimal:
        """Return the unclosed position size.

        Returns:
            Remaining native base units.
        """
        return self.opened - self.closed


def wallet_margin_sizes(positions: Iterable[WalletMarginPosition]) -> dict[str, WalletMarginSize]:
    """Aggregate gross long and short sizing without discarding the underlying identities.

    Args:
        positions: Validated venue positions.

    Returns:
        Gross long and short size for each native pair.
    """
    sizes: dict[str, WalletMarginSize] = {}
    for position in positions:
        current = sizes.get(position.instrument, WalletMarginSize())
        sizes[position.instrument] = (
            WalletMarginSize(current.long + position.remaining, current.short)
            if position.side == "buy"
            else WalletMarginSize(current.long, current.short + position.remaining)
        )
    return sizes


class UnattributedWalletFillsError(ValueError):
    """A legacy observation whose claimed fills require re-verification before admission."""

    def __init__(self, fills: dict[str, Decimal]) -> None:
        """Retain the untrusted claimed quantities only as repair lower bounds."""
        self.fills = fills
        super().__init__("Positive wallet fill lacks an attributed trade watermark")


@dataclass(frozen=True)
class WalletEvidence:
    """Account quantities and venue-confirmed working remainders from one read."""

    inventory: dict[str, Decimal]
    margin: dict[str, WalletMarginSize]
    working: dict[str, Decimal]
    fills: dict[str, Decimal] = field(default_factory=dict)
    fill_trade_ids: dict[str, tuple[str, ...]] = field(default_factory=dict)
    margin_positions: dict[str, WalletMarginPosition] = field(default_factory=dict)

    def document(self) -> JsonObject:
        """Serialize quantities without a binary floating-point conversion.

        Returns:
            Native account and working order quantities as exact decimal strings.
        """
        return {
            "inventory": {key: str(value) for key, value in self.inventory.items()},
            "margin": {
                key: {"long": str(value.long), "short": str(value.short)}
                for key, value in self.margin.items()
            },
            "working": {key: str(value) for key, value in self.working.items()},
            "fills": {key: str(value) for key, value in self.fills.items()},
            "fill_trade_ids": {key: list(ids) for key, ids in self.fill_trade_ids.items()},
            "margin_positions": {
                key: {
                    "order_id": position.order_id,
                    "instrument": position.instrument,
                    "side": position.side,
                    "opened": str(position.opened),
                    "closed": str(position.closed),
                }
                for key, position in self.margin_positions.items()
            },
        }

    @classmethod
    def from_document(cls, document: JsonObject) -> WalletEvidence:
        """Decode only finite nonnegative quantities from the durable observation.

        Args:
            document: Retained account and working order quantities.

        Returns:
            Validated wallet evidence for exposure calculation.
        """
        fills = _decimal_values(document["fills"])
        trade_ids = _fill_trade_ids(document.get("fill_trade_ids", {}))
        margin = _margin_values(document["margin"])
        positions = _margin_positions(document.get("margin_positions", {}))
        if "margin_positions" in document and wallet_margin_sizes(positions.values()) != margin:
            raise ValueError("Wallet margin positions do not reconcile to gross sizes")
        evidence = cls(
            _decimal_values(document["inventory"]),
            margin,
            _decimal_values(document["working"]),
            fills,
            trade_ids,
            positions,
        )
        positive = {key for key, filled in fills.items() if filled}
        attributed = {key for key, ids in trade_ids.items() if ids}
        if attributed - positive:
            raise ValueError("Attributed wallet trade watermark has no positive fill")
        if positive - attributed:
            raise UnattributedWalletFillsError({key: fills[key] for key in positive})
        return evidence


@dataclass(frozen=True)
class WalletVenueOrder:
    """Native identity, material and cumulative size from a Kraken working order."""

    exchange_id: str
    client_id: str
    instrument: str
    side: str
    quantity: Decimal
    filled: Decimal
    order_type: str
    price: Decimal | None
    leverage: int | None


def wallet_decimal(value: object) -> Decimal:
    """Reject absent, negative and nonfinite sizes before exposure accounting.

    Args:
        value: Raw venue or persisted numeric evidence.

    Returns:
        The exact finite nonnegative quantity.
    """
    if not isinstance(value, (str, int, float, Decimal)) or isinstance(value, bool):
        raise ValueError("Missing or invalid wallet quantity")
    result = Decimal(str(value))
    if not result.is_finite() or result < 0:
        raise ValueError("Negative or nonfinite wallet quantity")
    return result


def _decimal_values(value: object) -> dict[str, Decimal]:
    """Parse one quantity mapping from an observation."""
    if not isinstance(value, dict):
        raise ValueError("Wallet observation quantity map is missing")
    return {str(key): wallet_decimal(raw) for key, raw in value.items()}


def _margin_values(value: object) -> dict[str, WalletMarginSize]:
    """Recover both margin sides without accepting an unsigned gross balance."""
    if not isinstance(value, dict):
        raise ValueError("Wallet observation margin map is missing")
    result: dict[str, WalletMarginSize] = {}
    for key, raw in value.items():
        sizes = _decimal_values(raw)
        result[str(key)] = WalletMarginSize(sizes["long"], sizes["short"])
    return result


def _margin_positions(value: object) -> dict[str, WalletMarginPosition]:
    """Recover per-trade margin scope and quantities from a prior observation."""
    if not isinstance(value, dict):
        raise ValueError("Missing wallet margin position identities")
    result: dict[str, WalletMarginPosition] = {}
    for key, raw in value.items():
        if not key or not isinstance(raw, dict):
            raise ValueError("Invalid wallet margin position evidence")
        fields = (raw[name] for name in ("order_id", "instrument", "side"))
        order_id, instrument, side = (_position_text(field) for field in fields)
        result[str(key)] = WalletMarginPosition(
            order_id, instrument, side, wallet_decimal(raw["opened"]), wallet_decimal(raw["closed"])
        )
    return result


def _position_text(value: object) -> str:
    """Read an exact text field without manufacturing an identity from another type."""
    if not isinstance(value, str):
        raise ValueError("Wallet margin position identity must be text")
    return value


def _fill_trade_ids(value: object) -> dict[str, tuple[str, ...]]:
    """Keep the exact credited trade IDs for each durable fill watermark."""
    if not isinstance(value, dict):
        raise ValueError("Missing wallet fill trade watermark")
    result: dict[str, tuple[str, ...]] = {}
    for key, raw in value.items():
        if not isinstance(raw, list) or not all(isinstance(item, str) and item for item in raw):
            raise ValueError("Invalid wallet fill trade watermark")
        ids = tuple(str(item) for item in raw)
        if len(set(ids)) != len(ids):
            raise ValueError("Duplicate wallet fill trade watermark")
        result[str(key)] = ids
    return result


@dataclass(frozen=True)
class WalletWorkingOrder:
    """One pending or confirmed working order, with its gross bound in EUR."""

    quantity: Decimal
    remaining: Decimal
    upper_eur: Decimal
    reduction: tuple[str, str] | None


def wallet_exposure_eur(
    gross_positions: Decimal,
    evidence: WalletEvidence,
    working: Iterable[WalletWorkingOrder],
) -> Decimal:
    """Value working remainders without allocating the same position twice.

    Give held inventory to the cheapest eligible sells first. This leaves the
    most expensive possible short remainder charged to the wallet regardless
    of the order in which the pending sells actually fill.

    Args:
        gross_positions: Fresh EUR value of held spot and gross margin positions.
        evidence: Held spot and paired long and short margin inventory.
        working: Outstanding order quantities and their EUR ceilings.

    Returns:
        Gross EUR exposure including outstanding orders.
    """
    available = {(asset, "spot"): size for asset, size in evidence.inventory.items()}
    for native, position in evidence.margin.items():
        available[native, "long"] = position.long
        available[native, "short"] = position.short
    with localcontext(_EXPOSURE_CONTEXT):
        total = gross_positions
        for order in sorted(working, key=lambda item: item.upper_eur / item.quantity):
            remainder = order.remaining
            if order.reduction is not None:
                held = available.get(order.reduction, Decimal(0))
                offset = min(remainder, held)
                available[order.reduction] = held - offset
                remainder -= offset
            total += order.upper_eur * remainder / order.quantity
        return total
