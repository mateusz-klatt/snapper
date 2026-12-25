"""Reason codes, durable vocabulary and the reduce-only rule of the live halt latch.

The latch is one wallet-wide stop for every live venue. While it is latched, a
live order may pass only when durable evidence proves that it strictly reduces
the existing position on its instrument and product:

- a margin or futures position is reduced only by an opposing order that
  carries the venue's ``reduce_only`` flag
- cash inventory is reduced only by an unlevered sell
- the quantity plus the full quantity of every other order on the same side
  and base asset, on any pair, fits inside the position until that order's
  wallet reservation closes

Refusal codes separate what can change from what cannot:

- :data:`LIVE_HALT_LATCHED`: the latch is set and the order does not only reduce
- :data:`LIVE_HALT_REDUCTION_UNPROVEN`: the latch is set and the order may be a
  reduction, but the evidence is missing, behind or still claimed by a sibling
- :data:`LIVE_HALT_STATE_UNAVAILABLE`: the latch itself cannot be read

The last two are in :data:`LIVE_HALT_RETRYABLE_CODES`. A system reduction
retries them instead of treating them as a final answer. Every other order is
refused.

:data:`LIVE_HALT_STATE_UNAVAILABLE` counts as evidence of a stop on purpose,
although it only says that nobody could read the latch. A stop may have been set
at that moment. If such an order ends refused, its paired group is never
flattened automatically, and a person decides. The other mistake would be worse:
closing a position by itself while the owner has stopped live trading.

:data:`LIVE_CAP_REDUCTION_UNPROVEN` is retryable too. A size cap raises it for a
possible reduction it cannot prove yet. It says nothing about the latch, so it
is not in :data:`LIVE_HALT_REFUSAL_CODES`, which count as evidence of a stop.

:data:`LIVE_WALLET_EXIT_CONTESTED` is retryable for the same reason and is no
evidence of a stop either. The wallet holds the whole exit, but another order
still claims part of it, and that claim ends with the other order.
"""

from dataclasses import dataclass
from decimal import ROUND_HALF_EVEN
from decimal import Decimal
from math import ulp
from typing import Final
from typing import Literal

LIVE_HALT_UNFENCED_VENUE: Final = "live_halt_unfenced_venue"
LIVE_HALT_LATCHED: Final[str] = "live_halt_latched"
LIVE_HALT_REDUCTION_UNPROVEN: Final[str] = "live_halt_reduction_unproven"
LIVE_HALT_STATE_UNAVAILABLE: Final[str] = "live_halt_state_unavailable"
LIVE_CAP_REDUCTION_UNPROVEN: Final[str] = "live_cap_reduction_unproven"
LIVE_WALLET_EXIT_CONTESTED: Final[str] = "live_wallet_exit_contested"
LIVE_HALT_REFUSAL_CODES: Final[frozenset[str]] = frozenset(
    {
        LIVE_HALT_REDUCTION_UNPROVEN,
        LIVE_HALT_STATE_UNAVAILABLE,
        LIVE_HALT_LATCHED,
        LIVE_HALT_UNFENCED_VENUE,
    }
)
LIVE_REDUCTION_UNPROVEN_CODES: Final[frozenset[str]] = frozenset(
    {LIVE_HALT_REDUCTION_UNPROVEN, LIVE_CAP_REDUCTION_UNPROVEN, LIVE_WALLET_EXIT_CONTESTED}
)
LIVE_HALT_RETRYABLE_CODES: Final[frozenset[str]] = LIVE_REDUCTION_UNPROVEN_CODES | {
    LIVE_HALT_STATE_UNAVAILABLE
}

LIVE_HALT_SCOPE: Final[str] = "live"
"""Single latch identity. One latch stops every live wallet and venue."""

LiveHaltStateName = Literal["latched", "released"]
LiveHaltActorKind = Literal["owner", "operator", "system"]
LiveHaltTransport = Literal["rest", "cli", "system"]

LIVE_HALT_STATE_LATCHED: Final[LiveHaltStateName] = "latched"
LIVE_HALT_STATE_RELEASED: Final[LiveHaltStateName] = "released"

CK_LIVE_HALT_SCOPE: Final[str] = "scope = 'live'"
CK_LIVE_HALT_STATE: Final[str] = "state IN ('latched', 'released')"
CK_LIVE_HALT_ACTOR_KIND: Final[str] = "actor_kind IN ('owner', 'operator', 'system')"
CK_LIVE_HALT_EPISODE: Final[str] = (
    "(state = 'latched' AND latched_at IS NOT NULL AND episode_id IS NOT NULL) OR "
    "(state = 'released' AND latched_at IS NULL)"
)

LIVE_HALT_CANCEL_KEY_PREFIX: Final[str] = "live-halt"
"""Leading segment of the idempotency key on every sweep cancel command."""

LIVE_HALT_ORDER_DECISION_TYPE: Final[str] = "live-halt-order-decision"
"""Control audit message type recording per-order keep, wait or cancel transitions."""

OrderKeepDecision = Literal["keep", "cancel", "wait"]
"""Per-order sweep decision for a working pre-stop order under a live halt."""


def live_halt_cancel_key(episode_id: str, target_command_public_id: str, attempt: int) -> str:
    """Build the idempotency key of one sweep cancel attempt.

    Args:
        episode_id: Latch episode that owns the sweep.
        target_command_public_id: Working order command being cancelled.
        attempt: One-based attempt number for this target in this episode.

    Returns:
        A key that is unique per episode, target and attempt.
    """
    return f"{LIVE_HALT_CANCEL_KEY_PREFIX}:{episode_id}:{target_command_public_id}:{attempt}"


def live_halt_cancel_attempt(key: str | None) -> int | None:
    """Read the attempt number back from a sweep cancel idempotency key.

    Args:
        key: Stored idempotency key.

    Returns:
        The attempt number, or None when the key is not a sweep cancel key.
    """
    parts = (key or "").split(":")
    if len(parts) != 4 or parts[0] != LIVE_HALT_CANCEL_KEY_PREFIX:
        return None
    if not parts[3].isascii() or not parts[3].isdigit():
        return None
    return int(parts[3])


ReductionVerdict = Literal["reduces", "increases", "unproven"]
"""Outcome of the reduce-only rule for one order under a set latch."""

PositionProduct = Literal["cash", "margin"]
"""Product that holds a position: owned inventory, or a borrowed or derivative one."""


@dataclass(frozen=True, slots=True)
class ReductionEvidence:
    """Durable facts about the position an order claims to reduce.

    Attributes:
        position: Signed position in base units.
        product: Product that holds the whole position, or None when its
            fills are mixed or cannot be attributed.
        committed_same_side: Full claimed quantity of other active siblings
            on the same side and base asset.
    """

    position: Decimal
    product: PositionProduct | None
    committed_same_side: Decimal


_FLOAT_NOISE_MAX_ULPS = 8
"""Largest float-summation error of a position, in units in the last place.

Every fill adds at most half a unit.
"""

_FLOAT_NOISE_MAX = Decimal("5e-11")
"""Absolute ceiling for float noise, half of the tenth decimal.

Kraken keeps spot balances to at most ten decimals, so a larger difference can
be a real remainder however big the position is.
"""


def within_close_noise(projected: Decimal, target: Decimal) -> bool:
    """Compare a projected position with the intended whole-lot close.

    Args:
        projected: Float sum of fills in base units.
        target: Exact quantity of the close including any siblings.

    Returns:
        Whether the error fits both the float and absolute noise ceilings.
    """
    noise = min(Decimal(ulp(float(target))) * _FLOAT_NOISE_MAX_ULPS, _FLOAT_NOISE_MAX)
    return abs(projected - target) <= noise


def remaining_claim(quantity: Decimal, executed: Decimal) -> Decimal:
    """Return how much of a venue's executed total the durable executions still lack.

    A shortfall within float projection noise is zero.

    Args:
        quantity: Exact total the venue reports or the events state.
        executed: Exact executions the durable record shows.

    Returns:
        The nonnegative shortfall.
    """
    missing = quantity - executed
    if missing <= 0 or within_close_noise(executed, quantity):
        return Decimal(0)
    return missing


@dataclass(frozen=True, slots=True)
class OrderExecution:
    """Durable execution evidence of one ended order.

    Attributes:
        executed: Exact gross executions accounted for the order.
        cumulative: The largest cumulative executed quantity from a durable
            ``order_terminal`` event or a filled ``fill_observed`` event, or
            None when no such event states one.
        floor: The least the venue must have executed by any fill row,
            identified or not, including a cumulative it called partial. It
            only exposes a reported total that is too low.
        step: The venue's quantity step of the instrument, or None when the
            catalog does not know it. Totals that float rows carry are
            compared on this step, see :func:`on_step`.
        final_totals: All final cumulative statements, including explicit zeros.
    """

    executed: Decimal
    cumulative: Decimal | None
    floor: Decimal = Decimal(0)
    step: Decimal | None = None
    final_totals: tuple[Decimal, ...] = ()

    def conflicting_total(self, reported: Decimal) -> Decimal | None:
        """Find a final statement that disagrees with the terminal report.

        Args:
            reported: Finite cumulative quantity from the terminal report.

        Returns:
            The first contradictory statement, or None when every final agrees.
        """
        expected = on_step(reported, self.step)
        return next(
            (
                value
                for value in self.final_totals or (self.cumulative,)
                if value is not None and on_step(value, self.step) != expected
            ),
            None,
        )


def on_step(quantity: Decimal, step: Decimal | None) -> Decimal:
    """Round a quantity to the venue's quantity step, so float rows compare exactly.

    A venue never executes a fraction of its step, so a total read from a
    float column and the venue's own text agree once both sit on the step.
    Without a known step the quantity stays exact, and a float error then
    reads as a disagreement, which keeps the reservation open.

    Args:
        quantity: Exact or float-derived quantity.
        step: The instrument's quantity step, or None.

    Returns:
        The quantity on the nearest step, or unchanged without one.
    """
    if step is None:
        return quantity
    return quantity.quantize(step, rounding=ROUND_HALF_EVEN)


def _exceeds(quantity: Decimal, available: Decimal) -> bool:
    """Ignore only the float projection error tolerated by live close sizing."""
    return quantity > available and not within_close_noise(available, quantity)


def reduction_verdict(
    side: str, quantity: Decimal, product: PositionProduct, evidence: ReductionEvidence
) -> ReductionVerdict:
    """Decide whether an order can only shrink the existing position.

    Args:
        side: ``buy`` or ``sell``.
        quantity: Order quantity in the position's base units.
        product: Product the order trades.
        evidence: Durable facts about the position and its sibling orders.

    Returns:
        ``reduces`` when every fact is proven, ``increases`` when the order
        cannot be a pure reduction, and ``unproven`` when the order would fit
        the position but a fact is missing or a sibling still claims it.
    """
    if not all(
        value.is_finite() for value in (evidence.position, quantity, evidence.committed_same_side)
    ):
        return "unproven"
    if quantity <= 0 or side not in ("buy", "sell"):
        return "increases"
    available = evidence.position if side == "sell" else -evidence.position
    if available <= 0 or _exceeds(quantity, available):
        return "increases"
    if evidence.product is None:
        return "unproven"
    if evidence.product != product:
        return "increases"
    if evidence.committed_same_side < 0 or _exceeds(
        quantity + evidence.committed_same_side, available
    ):
        return "unproven"
    return "reduces"
