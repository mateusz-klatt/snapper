"""Pure verification policy for below-minimum Kraken Spot margin residual closes.

A Kraken Spot margin order can partially fill below the venue's minimum order
size and cancel the rest. An explicit-volume reduce-only order for the actual
remainder fails with ``EOrder:Order minimum not met``, while an order sized to
the original minimum fails Snapper's local exit-coverage check.

Kraken's ``AddOrder`` endpoint accepts ``volume="0"`` on a leveraged closing
order to close all open margin positions on that pair and side. Because that
command is account-wide for the pair and side, Snapper permits it only when
fresh authenticated venue evidence and durable local state prove all of:

1. The requested close is a leveraged, ``reduce_only`` market order without
   ``post_only`` whose size is strictly below Kraken's order minimum. Resting
   limit orders are refused because Kraken's ``deadline`` bounds matching-engine
   admission rather than GTC resting lifetime, so a resting ``volume="0"`` limit
   order could later close a newly opened position.
2. The venue snapshot is fresh, belongs to the wallet's account, includes
   per-position ``OpenPositions`` provenance, and the venue client supports both
   per-position reading and the ``volume="0"`` wire flag inseparably.
3. No open venue orders, unreadable venue orders, sibling wallet reservations,
   unresolved order-resolution guards, or contradicted orders exist on the pair.
4. No opposite-side margin position exists on the pair, every matching-side
   position is ``open`` with positive remaining volume, and all matching rows
   belong to a single opening venue order owned by this wallet's live margin
   records with unambiguous strategy ownership (and matching any opening order,
   native account, and owner strategy pinned at reservation time).
5. Local durable fills are fully projected, the local shard pool is ``margin``,
   venue remaining quantity is lattice-aligned on any configured step, requested
   close quantity equals the exact venue remaining total without rounding, and
   local float-stored position agrees within strict floating-point tolerance.

Every refusal of a genuine below-minimum margin residual marks an incident as
required so the operator receives a visible, recoverable alert instead of a
silent dead end.
"""

from collections.abc import Callable
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
from decimal import InvalidOperation
from typing import Final
from typing import Literal

from snapper.core.json_types import JsonObject

LIVE_MARGIN_RESIDUAL_STALE_SNAPSHOT: Final[str] = "live_margin_residual_stale_snapshot"
LIVE_MARGIN_RESIDUAL_OUTSTANDING_EXIT: Final[str] = "live_margin_residual_outstanding_exit"
LIVE_MARGIN_RESIDUAL_AMBIGUOUS_OWNERSHIP: Final[str] = "live_margin_residual_ambiguous_ownership"
LIVE_MARGIN_RESIDUAL_MULTIPLE_POSITIONS: Final[str] = "live_margin_residual_multiple_positions"
LIVE_MARGIN_RESIDUAL_OPPOSITE_SIDE_OPEN: Final[str] = "live_margin_residual_opposite_side_open"
LIVE_MARGIN_RESIDUAL_POSITION_MISMATCH: Final[str] = "live_margin_residual_position_mismatch"
LIVE_MARGIN_RESIDUAL_QUANTITY_MISMATCH: Final[str] = "live_margin_residual_quantity_mismatch"
LIVE_MARGIN_RESIDUAL_ORDER_TYPE_UNSUPPORTED: Final[str] = (
    "live_margin_residual_order_type_unsupported"
)
LIVE_MARGIN_RESIDUAL_CAPABILITY_UNAVAILABLE: Final[str] = (
    "live_margin_residual_capability_unavailable"
)
LIVE_MARGIN_RESIDUAL_LIMITS_UNAVAILABLE: Final[str] = "live_margin_residual_limits_unavailable"
LIVE_MARGIN_RESIDUAL_VENUE_REJECTED: Final[str] = "live_margin_residual_venue_rejected"

LIVE_MARGIN_RESIDUAL_REFUSAL_CODES: Final[frozenset[str]] = frozenset(
    {
        LIVE_MARGIN_RESIDUAL_STALE_SNAPSHOT,
        LIVE_MARGIN_RESIDUAL_OUTSTANDING_EXIT,
        LIVE_MARGIN_RESIDUAL_AMBIGUOUS_OWNERSHIP,
        LIVE_MARGIN_RESIDUAL_MULTIPLE_POSITIONS,
        LIVE_MARGIN_RESIDUAL_OPPOSITE_SIDE_OPEN,
        LIVE_MARGIN_RESIDUAL_POSITION_MISMATCH,
        LIVE_MARGIN_RESIDUAL_QUANTITY_MISMATCH,
        LIVE_MARGIN_RESIDUAL_ORDER_TYPE_UNSUPPORTED,
        LIVE_MARGIN_RESIDUAL_CAPABILITY_UNAVAILABLE,
        LIVE_MARGIN_RESIDUAL_LIMITS_UNAVAILABLE,
        LIVE_MARGIN_RESIDUAL_VENUE_REJECTED,
    }
)

_ALLOWED_RESIDUAL_CLOSE_TYPES: Final[frozenset[str]] = frozenset({"market"})
_LOCAL_FLOAT_ABS_TOLERANCE: Final[Decimal] = Decimal("1e-12")
_LOCAL_FLOAT_REL_TOLERANCE: Final[Decimal] = Decimal("1e-9")
_STEP_TOLERANCE_DIVISOR: Final[Decimal] = Decimal("1000")

type MarginPoolFinancing = Literal["flat", "spot", "margin", "unknown", "conflict"]
type MarginResidualOutcome = Literal["not_applicable", "approved", "refused"]


def _nonneg_decimal(value: object, label: str) -> Decimal:
    """Parse a finite nonnegative decimal without accepting booleans."""
    if not isinstance(value, (str, int, float, Decimal)) or isinstance(value, bool):
        raise ValueError(f"Invalid {label}")
    try:
        parsed = Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError(f"Invalid {label}") from exc
    if not parsed.is_finite() or parsed < 0:
        raise ValueError(f"Invalid {label}")
    return parsed


def _positive_decimal(value: object, label: str) -> Decimal:
    """Parse a strictly positive finite decimal."""
    parsed = _nonneg_decimal(value, label)
    if parsed <= 0:
        raise ValueError(f"{label} must be positive")
    return parsed


def _require_nonblank_str(value: object, label: str) -> str:
    """Require a non-blank string field."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"Missing or invalid {label}")
    return value.strip()


@dataclass(frozen=True, slots=True)
class MarginOpenPosition:
    """One individual Kraken Spot ``OpenPositions`` record with opening order identity.

    Attributes:
        position_id: Kraken position key from ``OpenPositions``.
        ordertxid: Kraken opening order transaction ID that created this position.
        instrument: Canonical native ``BASE-QUOTE`` symbol.
        side: Opening direction (``buy`` for long, ``sell`` for short).
        volume: Total opened base quantity.
        closed: Base quantity already closed on this position.
        status: Venue position status (normally ``open`` or ``closing``).
    """

    position_id: str
    ordertxid: str
    instrument: str
    side: Literal["buy", "sell"]
    volume: Decimal
    closed: Decimal
    status: str = "open"

    def __post_init__(self) -> None:
        """Validate all identity, direction, status, and quantity invariants."""
        if (
            not self.position_id.strip()
            or not self.ordertxid.strip()
            or not self.instrument.strip()
            or not self.status.strip()
        ):
            raise ValueError("Margin open position requires non-blank identity fields")
        if self.side not in ("buy", "sell"):
            raise ValueError("Invalid margin open position side")
        if not self.volume.is_finite() or self.volume <= 0:
            raise ValueError("Invalid margin open position volume")
        if not self.closed.is_finite() or self.closed < 0 or self.closed > self.volume:
            raise ValueError("Invalid margin open position closed quantity")

    @property
    def remaining(self) -> Decimal:
        """Return remaining unclosed base quantity on this position.

        Returns:
            Unclosed base quantity ``volume - closed``.
        """
        return self.volume - self.closed

    @property
    def position_side(self) -> Literal["long", "short"]:
        """Return ``long`` for a buy opening or ``short`` for a sell opening.

        Returns:
            Position direction derived from the opening order side.
        """
        return "long" if self.side == "buy" else "short"

    def document(self) -> JsonObject:
        """Serialize with exact decimal text for wallet observation storage.

        Returns:
            Lossless JSON-compatible mapping for persistence.
        """
        return {
            "position_id": self.position_id,
            "ordertxid": self.ordertxid,
            "instrument": self.instrument,
            "side": self.side,
            "volume": str(self.volume),
            "closed": str(self.closed),
            "status": self.status,
        }

    @classmethod
    def from_document(cls, document: JsonObject) -> MarginOpenPosition:
        """Decode a persisted margin open position fail-closed.

        Args:
            document: Persisted mapping written by :meth:`document`.

        Returns:
            Validated :class:`MarginOpenPosition`.
        """
        raw_side = _require_nonblank_str(document.get("side"), "margin position side")
        if raw_side == "buy":
            side: Literal["buy", "sell"] = "buy"
        elif raw_side == "sell":
            side = "sell"
        else:
            raise ValueError("Invalid margin open position side")
        return cls(
            position_id=_require_nonblank_str(document.get("position_id"), "position_id"),
            ordertxid=_require_nonblank_str(document.get("ordertxid"), "ordertxid"),
            instrument=_require_nonblank_str(document.get("instrument"), "instrument"),
            side=side,
            volume=_positive_decimal(document.get("volume"), "volume"),
            closed=_nonneg_decimal(document.get("closed"), "closed"),
            status=_require_nonblank_str(document.get("status"), "status"),
        )


def parse_kraken_open_positions(
    raw_result: Mapping[str, object],
    resolve_pair: Callable[[str], str | None],
) -> tuple[MarginOpenPosition, ...]:
    """Parse Kraken ``OpenPositions`` preserving per-position provenance.

    Args:
        raw_result: Authenticated ``result`` mapping returned by Kraken
            ``OpenPositions``.
        resolve_pair: Resolver converting Kraken pair names to native symbols.

    Returns:
        Deterministic tuple of validated :class:`MarginOpenPosition` entries
        sorted by ``position_id``.

    Raises:
        ValueError: When any position entry is malformed, lacks opening order
            provenance, uses an unknown pair or side, or carries invalid sizes.
    """
    parsed: list[MarginOpenPosition] = []
    seen_ids: set[str] = set()
    for raw_id, raw_entry in sorted(raw_result.items(), key=lambda item: str(item[0])):
        position_id = _require_nonblank_str(raw_id, "Kraken margin position id")
        if position_id in seen_ids:
            raise ValueError("Duplicate Kraken margin position id")
        seen_ids.add(position_id)
        if not isinstance(raw_entry, Mapping):
            raise ValueError("Malformed Kraken margin position")
        pair_text = _require_nonblank_str(raw_entry.get("pair"), "Kraken margin position pair")
        native = resolve_pair(pair_text)
        if native is None:
            raise ValueError("Unidentified Kraken margin position")
        raw_side = raw_entry.get("type")
        if raw_side == "buy":
            side: Literal["buy", "sell"] = "buy"
        elif raw_side == "sell":
            side = "sell"
        else:
            raise ValueError("Unidentified Kraken margin position")
        ordertxid = _require_nonblank_str(
            raw_entry.get("ordertxid"), "Kraken margin position ordertxid"
        )
        if "posstatus" not in raw_entry or "vol_closed" not in raw_entry:
            raise ValueError("Kraken margin position requires explicit posstatus and vol_closed")
        status = _require_nonblank_str(
            raw_entry["posstatus"], "Kraken margin position status"
        ).lower()
        opened = _positive_decimal(raw_entry.get("vol"), "Kraken margin position volume")
        closed = _nonneg_decimal(raw_entry["vol_closed"], "Kraken margin position closed")
        if closed > opened:
            raise ValueError("Invalid Kraken margin position quantities")
        parsed.append(
            MarginOpenPosition(
                position_id=position_id,
                ordertxid=ordertxid,
                instrument=native,
                side=side,
                volume=opened,
                closed=closed,
                status=status,
            )
        )
    return tuple(sorted(parsed, key=lambda item: item.position_id))


@dataclass(frozen=True, slots=True)
class BelowMinMarginClosePin:
    """Verified below-minimum margin close identity pinned from reserve to claim.

    Attributes:
        opening_ordertxid: Sole Kraken opening order ID verified at reservation.
        account_id: Native Kraken account ID verified at reservation.
        owner_strategy_id: Sole strategy attribution verified at reservation, or
            None when the position belonged exclusively to manual/unattributed orders.
    """

    opening_ordertxid: str
    account_id: str
    owner_strategy_id: str | None = None

    def __post_init__(self) -> None:
        """Require non-blank opening order and native account identities."""
        if not self.opening_ordertxid.strip() or not self.account_id.strip():
            raise ValueError("Below-minimum margin close pin requires opening order and account")
        if self.owner_strategy_id is not None and not self.owner_strategy_id.strip():
            raise ValueError("Below-minimum margin close owner_strategy_id cannot be blank")

    def document(self) -> JsonObject:
        """Serialize pinned close identity for ``LiveWalletReservation.intent``.

        Returns:
            JSON-compatible mapping preserving exact opening order, account, and strategy.
        """
        return {
            "opening_ordertxid": self.opening_ordertxid,
            "account_id": self.account_id,
            "owner_strategy_id": self.owner_strategy_id,
        }

    @classmethod
    def from_document(cls, document: JsonObject) -> BelowMinMarginClosePin:
        """Decode a persisted below-minimum margin close pin fail-closed.

        Args:
            document: Mapping written by :meth:`document`.

        Returns:
            Validated :class:`BelowMinMarginClosePin`.
        """
        if "owner_strategy_id" not in document:
            raise ValueError("Missing owner_strategy_id in below-minimum margin close pin")
        raw_strategy = document["owner_strategy_id"]
        if raw_strategy is not None and (
            not isinstance(raw_strategy, str) or not raw_strategy.strip()
        ):
            raise ValueError("Invalid owner_strategy_id in below-minimum margin close pin")
        return cls(
            opening_ordertxid=_require_nonblank_str(
                document.get("opening_ordertxid"), "opening_ordertxid"
            ),
            account_id=_require_nonblank_str(document.get("account_id"), "account_id"),
            owner_strategy_id=None if raw_strategy is None else raw_strategy.strip(),
        )


@dataclass(frozen=True, slots=True)
class MarginResidualLimits:
    """Venue minimum sizing thresholds for one Kraken Spot pair.

    Attributes:
        min_order_size: Minimum accepted base order quantity on Kraken.
        min_notional: Optional minimum quote notional cost on Kraken.
        quantity_step: Optional venue base quantity increment for step alignment.
    """

    min_order_size: Decimal
    min_notional: Decimal | None = None
    quantity_step: Decimal | None = None

    def __post_init__(self) -> None:
        """Require positive finite thresholds."""
        if not self.min_order_size.is_finite() or self.min_order_size <= 0:
            raise ValueError("min_order_size must be positive and finite")
        if self.min_notional is not None and (
            not self.min_notional.is_finite() or self.min_notional <= 0
        ):
            raise ValueError("min_notional must be positive and finite")
        if self.quantity_step is not None and (
            not self.quantity_step.is_finite() or self.quantity_step <= 0
        ):
            raise ValueError("quantity_step must be positive and finite")

    def is_below_minimum(self, quantity: Decimal, price: Decimal | None) -> bool:
        """Return whether ``quantity`` falls below the pair's minimum volume or notional.

        Args:
            quantity: Requested base quantity.
            price: Limit or fresh mark price in quote currency, if available.

        Returns:
            True when ``quantity`` is strictly below ``min_order_size`` or its
            priced quote notional is strictly below ``min_notional``.
        """
        if quantity < self.min_order_size:
            return True
        if self.min_notional is not None and price is not None and price > 0:
            return quantity * price < self.min_notional
        return False


@dataclass(frozen=True, slots=True)
class MarginResidualOrderRequest:
    """Order parameters being evaluated for a below-minimum margin residual close.

    Attributes:
        instrument: Native ``BASE-QUOTE`` pair.
        side: Closing order side (``buy`` closes short, ``sell`` closes long).
        order_type: Wire order type (only ``market`` is permitted for ``volume="0"``).
        quantity: Exact requested base quantity.
        price: Limit price when ``order_type == "limit"``, otherwise None.
        leverage: Positive integer margin leverage.
        reduce_only: Whether venue-enforced ``reduce_only`` is requested.
        post_only: Whether maker-only placement was requested.
        expected_strategy_id: Optional strategy attribution that must own the position.
        expected_opening_ordertxid: Optional sole opening order pinned at reservation.
        expected_owner_strategy: Optional exact 1-tuple ``(strategy_id_or_None,)``
            pinned at reservation so claim cannot silently switch between manual and
            strategy ownership or between two strategies.
        explicit_below_min: True when the caller explicitly asked for the
            below-minimum close path, making missing venue limits a hard refusal.
    """

    instrument: str
    side: Literal["buy", "sell"]
    order_type: str
    quantity: Decimal
    price: Decimal | None
    leverage: int | None
    reduce_only: bool
    post_only: bool = False
    expected_strategy_id: str | None = None
    expected_opening_ordertxid: str | None = None
    expected_owner_strategy: tuple[str | None] | None = None
    explicit_below_min: bool = False


@dataclass(frozen=True, slots=True)
class MarginResidualOwnership:
    """Durable local ownership and position evidence for one Kraken Spot pair.

    Attributes:
        owned_order_ids: Venue order IDs proven to belong to live Kraken margin
            ``Order`` and ``TradeCommand`` records of this wallet and pair.
        owner_strategies: Distinct strategy attributions behind those owned orders.
        local_position: Signed durable local position quantity (``+`` long, ``-`` short).
        local_pool_financing: Active pool financing classified from durable fills.
        local_position_behind_fills: True when ``Position`` has not consumed all fills.
    """

    owned_order_ids: frozenset[str]
    owner_strategies: frozenset[str | None]
    local_position: Decimal
    local_pool_financing: MarginPoolFinancing
    local_position_behind_fills: bool


@dataclass(frozen=True, slots=True)
class MarginResidualSafetyState:
    """Fresh venue snapshot and concurrency barriers for one Kraken Spot pair.

    Attributes:
        snapshot_fresh: True when the account snapshot is complete and within max age.
        snapshot_account_matches: True when the snapshot belongs to the wallet's account.
        venue_positions_available: True only when per-position ``OpenPositions`` rows
            were captured in the snapshot.
        venue_positions: Captured open margin positions across the account.
        has_open_venue_orders_on_pair: True if any readable open order exists on the pair.
        has_unreadable_venue_orders_on_pair: True if any unreadable order can claim the pair.
        has_sibling_reservations_on_pair: True if any other active reservation touches the pair.
        has_unresolved_order_guards_on_pair: True if any other open order guard exists on the pair.
        has_contradicted_orders_on_pair: True if any contradicted reservation touches the pair.
        limits: Venue minimum sizing thresholds for the pair, if available.
        mark_price: Optional fresh quote mark price used to evaluate ``min_notional``.
        venue_volume_zero_supported: True only when the execution adapter supports both
            per-position ``OpenPositions`` capture and sending Kraken ``volume="0"``.
    """

    snapshot_fresh: bool
    snapshot_account_matches: bool
    venue_positions_available: bool
    venue_positions: tuple[MarginOpenPosition, ...]
    has_open_venue_orders_on_pair: bool
    has_unreadable_venue_orders_on_pair: bool
    has_sibling_reservations_on_pair: bool
    has_unresolved_order_guards_on_pair: bool
    has_contradicted_orders_on_pair: bool
    limits: MarginResidualLimits | None
    mark_price: Decimal | None = None
    venue_volume_zero_supported: bool = True


@dataclass(frozen=True, slots=True)
class MarginResidualDecision:
    """Outcome of below-minimum margin residual close verification.

    Attributes:
        outcome: ``not_applicable`` for normal explicit-volume orders,
            ``approved`` when ``volume="0"`` is proven safe for this exact close,
            or ``refused`` when the below-minimum close must be blocked.
        use_venue_volume_zero: True only when ``outcome == "approved"``.
        reason: Stable machine-readable refusal reason when refused, else None.
        detail: Human-readable explanation of the verification decision.
        verified_quantity: Exact verified remaining exposure when approved.
        verified_opening_ordertxid: Sole verified opening order ID when approved.
        verified_owner_strategy_id: Sole verified owner strategy ID when approved,
            or None when exclusively manual/unattributed.
        incident_required: True when a below-minimum residual cannot be closed
            safely and requires a visible, recoverable operator incident.
    """

    outcome: MarginResidualOutcome
    use_venue_volume_zero: bool
    reason: str | None
    detail: str
    verified_quantity: Decimal | None = None
    verified_opening_ordertxid: str | None = None
    verified_owner_strategy_id: str | None = None
    incident_required: bool = False


def _refuse(reason: str, detail: str, *, incident_required: bool = True) -> MarginResidualDecision:
    """Build a fail-closed refusal decision."""
    return MarginResidualDecision(
        outcome="refused",
        use_venue_volume_zero=False,
        reason=reason,
        detail=detail,
        incident_required=incident_required,
    )


def _not_applicable(detail: str) -> MarginResidualDecision:
    """Build a pass-through decision for orders outside below-minimum residual closing."""
    return MarginResidualDecision(
        outcome="not_applicable",
        use_venue_volume_zero=False,
        reason=None,
        detail=detail,
        incident_required=False,
    )


def is_below_min_margin_close_applicable(
    order: MarginResidualOrderRequest,
    limits: MarginResidualLimits | None,
    mark_price: Decimal | None = None,
) -> MarginResidualDecision | None:
    """Fast-path check deciding whether ``order`` requires below-minimum close verification.

    Args:
        order: Candidate close order terms.
        limits: Venue pair minimum limits, or None if unavailable.
        mark_price: Optional quote mark for an explicitly requested below-minimum check.

    Returns:
        A pass-through or refusal :class:`MarginResidualDecision` when full
        below-minimum verification is unnecessary, or None when full verification
        must proceed.
    """
    if order.leverage is None or order.leverage <= 0 or not order.reduce_only:
        return _not_applicable("order is not a leveraged reduce-only close")
    if not order.quantity.is_finite() or order.quantity <= 0:
        return _refuse(
            LIVE_MARGIN_RESIDUAL_QUANTITY_MISMATCH,
            "requested close quantity must be positive and finite",
        )
    if limits is None:
        if order.explicit_below_min:
            return _refuse(
                LIVE_MARGIN_RESIDUAL_LIMITS_UNAVAILABLE,
                f"Kraken minimum order limits are unavailable for {order.instrument}",
            )
        return _not_applicable("pair minimum limits not configured; using explicit volume")
    ref_price = order.price
    if order.order_type != "limit":
        ref_price = mark_price if order.explicit_below_min else None
    if not limits.is_below_minimum(order.quantity, ref_price):
        return _not_applicable("requested close meets Kraken order minimum")
    return None


def _check_order_and_barriers(
    order: MarginResidualOrderRequest,
    state: MarginResidualSafetyState,
) -> MarginResidualDecision | None:
    """Verify order shape, capability, snapshot freshness, and absence of concurrent orders."""
    if order.order_type not in _ALLOWED_RESIDUAL_CLOSE_TYPES or order.post_only:
        return _refuse(
            LIVE_MARGIN_RESIDUAL_ORDER_TYPE_UNSUPPORTED,
            (
                "below-minimum margin volume=0 close requires a non-post-only market order; "
                "resting limit orders are not bounded by AddOrder deadline"
            ),
        )
    if not state.venue_volume_zero_supported:
        return _refuse(
            LIVE_MARGIN_RESIDUAL_CAPABILITY_UNAVAILABLE,
            "venue adapter lacks inseparable OpenPositions reader and volume=0 wire capability",
        )
    if (
        not state.snapshot_fresh
        or not state.snapshot_account_matches
        or not state.venue_positions_available
    ):
        return _refuse(
            LIVE_MARGIN_RESIDUAL_STALE_SNAPSHOT,
            "fresh authenticated snapshot with OpenPositions provenance is required",
        )
    if any(
        (
            state.has_open_venue_orders_on_pair,
            state.has_unreadable_venue_orders_on_pair,
            state.has_sibling_reservations_on_pair,
            state.has_unresolved_order_guards_on_pair,
            state.has_contradicted_orders_on_pair,
        )
    ):
        return _refuse(
            LIVE_MARGIN_RESIDUAL_OUTSTANDING_EXIT,
            f"outstanding orders, reservations, or guards block closing {order.instrument}",
        )
    return None


def _local_float_tolerance(venue_total: Decimal, step: Decimal | None) -> Decimal:
    """Bound local float-storage comparison strictly below any real step discrepancy."""
    base = max(_LOCAL_FLOAT_ABS_TOLERANCE, abs(venue_total) * _LOCAL_FLOAT_REL_TOLERANCE)
    if step is not None:
        return min(base, step / _STEP_TOLERANCE_DIVISOR)
    return base


def _select_sole_target_positions(
    order: MarginResidualOrderRequest,
    state: MarginResidualSafetyState,
) -> tuple[str, tuple[MarginOpenPosition, ...]] | MarginResidualDecision:
    """Verify exact single-order venue margin exposure on the closing side only."""
    target_open_side: Literal["buy", "sell"] = "sell" if order.side == "buy" else "buy"
    pair_positions = tuple(
        pos for pos in state.venue_positions if pos.instrument == order.instrument
    )
    if any(pos.side != target_open_side for pos in pair_positions):
        return _refuse(
            LIVE_MARGIN_RESIDUAL_OPPOSITE_SIDE_OPEN,
            f"opposite-side margin position is open on {order.instrument}",
        )
    if not pair_positions:
        return _refuse(
            LIVE_MARGIN_RESIDUAL_POSITION_MISMATCH,
            f"no open Kraken margin position found on {order.instrument} to close",
        )
    if any(pos.status != "open" or pos.remaining <= 0 for pos in pair_positions):
        return _refuse(
            LIVE_MARGIN_RESIDUAL_OUTSTANDING_EXIT,
            f"margin position on {order.instrument} is already closing or has zero remainder",
        )
    opening_orders = {pos.ordertxid for pos in pair_positions}
    if len(opening_orders) != 1:
        return _refuse(
            LIVE_MARGIN_RESIDUAL_MULTIPLE_POSITIONS,
            (
                f"multiple opening margin orders ({len(opening_orders)}) exist on "
                f"{order.instrument}; volume=0 close would affect another position"
            ),
        )
    sole_ordertxid = next(iter(opening_orders))
    if (
        order.expected_opening_ordertxid is not None
        and sole_ordertxid != order.expected_opening_ordertxid
    ):
        return _refuse(
            LIVE_MARGIN_RESIDUAL_POSITION_MISMATCH,
            (
                f"opening margin order {sole_ordertxid} on {order.instrument} no longer matches "
                f"reserved opening order {order.expected_opening_ordertxid}"
            ),
        )
    return sole_ordertxid, pair_positions


def _verify_ownership_and_quantities(
    order: MarginResidualOrderRequest,
    ownership: MarginResidualOwnership,
    sole_ordertxid: str,
    target_positions: tuple[MarginOpenPosition, ...],
    step: Decimal | None,
) -> MarginResidualDecision:
    """Confirm unambiguous wallet/strategy ownership and exact lattice-aligned quantities."""
    if (
        ownership.local_position_behind_fills
        or ownership.local_pool_financing != "margin"
        or sole_ordertxid not in ownership.owned_order_ids
        or len(ownership.owner_strategies) != 1
    ):
        return _refuse(
            LIVE_MARGIN_RESIDUAL_AMBIGUOUS_OWNERSHIP,
            f"cannot prove exclusive local margin ownership of {sole_ordertxid} on {order.instrument}",
        )
    verified_strategy = next(iter(ownership.owner_strategies))
    if order.expected_strategy_id is not None and verified_strategy != order.expected_strategy_id:
        return _refuse(
            LIVE_MARGIN_RESIDUAL_AMBIGUOUS_OWNERSHIP,
            f"margin position on {order.instrument} does not belong exclusively to requested strategy",
        )
    if order.expected_owner_strategy is not None and (
        verified_strategy != order.expected_owner_strategy[0]
    ):
        return _refuse(
            LIVE_MARGIN_RESIDUAL_AMBIGUOUS_OWNERSHIP,
            f"margin position strategy owner on {order.instrument} changed since reservation",
        )
    expected_local = -ownership.local_position if order.side == "buy" else ownership.local_position
    if not expected_local.is_finite() or expected_local <= 0:
        return _refuse(
            LIVE_MARGIN_RESIDUAL_POSITION_MISMATCH,
            f"local margin position direction on {order.instrument} does not match {order.side} close",
        )
    venue_total = sum((pos.remaining for pos in target_positions), Decimal(0))
    if step is not None and venue_total % step != 0:
        return _refuse(
            LIVE_MARGIN_RESIDUAL_POSITION_MISMATCH,
            f"venue remaining margin {venue_total} is not aligned with step {step} on {order.instrument}",
        )
    if abs(expected_local - venue_total) > _local_float_tolerance(venue_total, step):
        return _refuse(
            LIVE_MARGIN_RESIDUAL_POSITION_MISMATCH,
            (
                f"venue remaining margin {venue_total} disagrees with local position "
                f"{expected_local} on {order.instrument}"
            ),
        )
    if order.quantity != venue_total:
        return _refuse(
            LIVE_MARGIN_RESIDUAL_QUANTITY_MISMATCH,
            (
                f"requested close {order.quantity} must match the exact remaining "
                f"margin exposure {venue_total} on {order.instrument}"
            ),
        )
    return MarginResidualDecision(
        outcome="approved",
        use_venue_volume_zero=True,
        reason=None,
        detail=(
            f"verified exclusive below-minimum margin close of {venue_total} "
            f"{order.instrument} (opening order {sole_ordertxid})"
        ),
        verified_quantity=venue_total,
        verified_opening_ordertxid=sole_ordertxid,
        verified_owner_strategy_id=verified_strategy,
        incident_required=False,
    )


def evaluate_below_min_margin_close(
    order: MarginResidualOrderRequest,
    ownership: MarginResidualOwnership,
    state: MarginResidualSafetyState,
) -> MarginResidualDecision:
    """Evaluate whether a below-minimum Kraken Spot margin close may use ``volume="0"``.

    Args:
        order: Requested close order terms.
        ownership: Durable local wallet, financing, strategy, and position evidence.
        state: Fresh venue snapshot, per-position ``OpenPositions``, and active
            concurrency barriers on the pair.

    Returns:
        :class:`MarginResidualDecision` approving ``volume="0"``, passing through
        for normal explicit-volume orders, or refusing with a stable reason code
        and incident flag.
    """
    early = is_below_min_margin_close_applicable(order, state.limits, state.mark_price)
    if early is not None:
        return early
    barrier = _check_order_and_barriers(order, state)
    if barrier is not None:
        return barrier
    selected = _select_sole_target_positions(order, state)
    if isinstance(selected, MarginResidualDecision):
        return selected
    sole_ordertxid, target_positions = selected
    step = None if state.limits is None else state.limits.quantity_step
    return _verify_ownership_and_quantities(
        order, ownership, sole_ordertxid, target_positions, step
    )
