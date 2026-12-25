"""Orders that an assistant proposes and that only the owner can turn into real ones.

A proposal never changes after it is stored, apart from its outcome. A different order is a
new proposal, so the owner can't confirm something that changed a second ago.
"""

from dataclasses import dataclass
from datetime import datetime
from datetime import timedelta
from typing import Final
from typing import Literal

ProposalStatus = Literal[
    "waiting", "confirming", "confirmed", "rejected", "withdrawn", "expired", "refused"
]
"""``confirming`` lasts while the owner's order is being made, and nobody else can decide then.
``refused`` means that the owner confirmed, but a check at that moment said no."""

MAX_WAITING_PROPOSALS: Final[int] = 5
"""How many proposals of one assistant may wait at once, so that it can't flood the list."""
MAX_REASON_LENGTH: Final[int] = 500
MAX_KEY_LENGTH: Final[int] = 128

CK_ORDER_PROPOSAL_MODE = "mode IN ('live', 'paper')"
CK_ORDER_PROPOSAL_SIDE = "side IN ('buy', 'sell')"
CK_ORDER_PROPOSAL_STATUS = (
    "status IN ('waiting', 'confirming', 'confirmed', 'rejected', 'withdrawn', "
    "'expired', 'refused')"
)
CK_ORDER_PROPOSAL_QUANTITY = "quantity > 0"
CK_ORDER_PROPOSAL_AMOUNTS = (
    "reference_price > 0 AND (price IS NULL OR price > 0) "
    "AND (stop_price IS NULL OR stop_price > 0) AND (leverage IS NULL OR leverage > 0)"
)
CK_ORDER_PROPOSAL_TYPE = "order_type IN ('market', 'limit', 'stop', 'stop_limit')"
CK_ORDER_PROPOSAL_EXPIRY = "expires_at > created_at"
CK_ORDER_PROPOSAL_DECIDED = "(status IN ('waiting', 'confirming')) = (decided_at IS NULL)"
CK_ORDER_PROPOSAL_CLAIMED = "status <> 'confirming' OR claimed_at IS NOT NULL"
CK_ORDER_PROPOSAL_PLAN = "(status = 'confirmed') = (plan_public_id IS NOT NULL)"
CK_ORDER_PROPOSAL_REFUSAL = "(status = 'refused') = (refusal_code IS NOT NULL)"


@dataclass(frozen=True, slots=True)
class ProposedOrder:
    """Exactly what will be sent if the owner confirms.

    Attributes:
        wallet_public_id: Wallet that the order uses.
        exchange: Venue that executes it.
        instrument: Native symbol.
        instrument_public_id: Identity of the instrument at the time of the proposal.
        mode: ``live`` or ``paper``.
        side: ``buy`` or ``sell``.
        order_type: ``market``, ``limit``, ``stop`` or ``stop_limit``.
        quantity: Size in units of the instrument.
        price: Limit price, if the type has one.
        stop_price: Trigger price, if the type has one.
        leverage: Leverage, if any.
        reduce_only: Whether the order may only reduce.
        post_only: Whether the order may only rest.
    """

    wallet_public_id: str
    exchange: str
    instrument: str
    instrument_public_id: str
    mode: str
    side: str
    order_type: str
    quantity: float
    price: float | None = None
    stop_price: float | None = None
    leverage: int | None = None
    reduce_only: bool = False
    post_only: bool = False


@dataclass(frozen=True, slots=True)
class ProposalWish:
    """What the assistant asks for, in its own words. A repeated call has the same.

    Attributes:
        order: The order.
        reason: Why the assistant proposes it.
        replaces: Public ID of the waiting proposal that this one replaces, or None.
    """

    order: ProposedOrder
    reason: str
    replaces: str | None


@dataclass(frozen=True, slots=True)
class Proposer:
    """The login of an assistant.

    Attributes:
        user_public_id: User in whose name it is signed in.
        client_id: Its OAuth client.
    """

    user_public_id: str
    client_id: str


@dataclass(frozen=True, slots=True)
class NewProposal:
    """A proposal that isn't stored yet.

    Attributes:
        order: What is proposed.
        proposer: Who proposes it.
        owner_user_public_id: Who may decide.
        idempotency_key: The same key from the same assistant names the same proposal.
        reason: The assistant's own words.
        reference_price: Price that the assistant's preview used.
        reference_price_at: Time of that price.
        valid_for: How long the owner can decide.
        replaces: Public ID of the waiting proposal that this one replaces, or None.
    """

    order: ProposedOrder
    proposer: Proposer
    owner_user_public_id: str
    idempotency_key: str
    reason: str
    reference_price: float
    reference_price_at: datetime
    valid_for: timedelta
    replaces: str | None = None


class ProposalRefusedError(Exception):
    """A proposal can't be stored.

    Attributes:
        code: Fixed code for the assistant.
    """

    def __init__(self, code: str) -> None:
        """Keep the code, which is also the text."""
        super().__init__(code)
        self.code = code
