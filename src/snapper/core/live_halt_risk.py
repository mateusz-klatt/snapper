"""Reason codes, durable vocabulary and the reduce-only rule of the live halt latch.

The latch is one wallet-wide stop for every live venue. While it is latched, a
live order may pass only when it strictly reduces the existing position on its
instrument: a sell against a long or held inventory, or a buy against a short,
whose quantity plus every other working order on the same side fits inside the
position. Every other live order is refused with :data:`LIVE_HALT_LATCHED`. An
unreadable or ambiguous latch refuses with :data:`LIVE_HALT_STATE_UNAVAILABLE`.
"""

from decimal import Decimal
from typing import Final
from typing import Literal

LIVE_HALT_LATCHED: Final[str] = "live_halt_latched"
LIVE_HALT_STATE_UNAVAILABLE: Final[str] = "live_halt_state_unavailable"
LIVE_HALT_REFUSAL_CODES: Final[frozenset[str]] = frozenset(
    {LIVE_HALT_LATCHED, LIVE_HALT_STATE_UNAVAILABLE}
)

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
CK_LIVE_HALT_LATCHED_AT: Final[str] = (
    "(state = 'latched' AND latched_at IS NOT NULL) OR "
    "(state = 'released' AND latched_at IS NULL)"
)

LIVE_HALT_CANCEL_KEY_PREFIX: Final[str] = "live-halt"
"""Leading segment of the idempotency key on every sweep cancel command."""


def live_halt_cancel_key(latch_public_id: str, target_command_public_id: str, attempt: int) -> str:
    """Build the idempotency key of one sweep cancel attempt.

    Args:
        latch_public_id: Latched version that owns the sweep.
        target_command_public_id: Working order command being cancelled.
        attempt: One-based attempt number for this target in this latch.

    Returns:
        A key that is unique per latch, target and attempt.
    """
    return f"{LIVE_HALT_CANCEL_KEY_PREFIX}:{latch_public_id}:{target_command_public_id}:{attempt}"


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


def strictly_reduces(
    position: Decimal, side: str, quantity: Decimal, working_same_side: Decimal
) -> bool:
    """Return whether an order can only shrink the existing position.

    Args:
        position: Signed live position on the order's instrument and wallet.
        side: ``buy`` or ``sell``.
        quantity: Order quantity in the position's base units.
        working_same_side: Quantity of other working orders on the same side.

    Returns:
        True when the order and its same-side siblings fit inside the position.
    """
    if not all(value.is_finite() for value in (position, quantity, working_same_side)):
        return False
    if quantity <= 0 or working_same_side < 0:
        return False
    if side == "sell":
        available = position
    elif side == "buy":
        available = -position
    else:
        return False
    return available > 0 and quantity + working_same_side <= available
