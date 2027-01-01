"""Funding of a futures keeper round, as Kraken booked it.

Kraken pays or charges funding while a perpetual position is open. The amounts here are its
own bookings from the account log, never an estimate from a rate. A positive amount is money
that we received.

A reading holds every booking of one round with Kraken's own ID and time, so the sum can
always be built again, and reading the same log twice counts nothing twice. It also holds
the executions of the round that the log confirms, with the fee that Kraken really booked.
"""

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Final
from typing import Literal

from snapper.core.types import TradeSideEnum

type FundingReadingStatus = Literal["complete", "partial", "unassigned"]
type FundingStatus = FundingReadingStatus | Literal["unknown", "none"]

CK_FUTURES_KEEPER_FUNDING_STATUS: Final[str] = "status IN ('complete', 'partial', 'unassigned')"
CK_FUTURES_KEEPER_FUNDING_AMOUNT: Final[str] = (
    "status = 'partial' OR (status = 'complete') = (funding_usd IS NOT NULL)"
)

_NOTHING: Final[Decimal] = Decimal(0)


@dataclass(frozen=True, slots=True)
class FundingPosting:
    """One amount of funding that Kraken booked.

    Attributes:
        posting_id: Kraken's ID of the log entry.
        booked_at: Kraken's time of the entry.
        amount_usd: Signed amount, above zero when we received it.
    """

    posting_id: int
    booked_at: datetime
    amount_usd: Decimal


@dataclass(frozen=True, slots=True)
class RoundExecution:
    """One execution of a round's order that the account log confirms.

    Attributes:
        execution_id: Kraken's ID.
        order_id: Client order ID, which names the order in the keeper's journal.
        side: Side of the order.
        executed_at: Kraken's time.
        size: Executed size, above zero.
        price_usd: Price.
        fee_usd: Fee that the log books in US dollars, below zero when we received one.
    """

    execution_id: str
    order_id: str
    side: TradeSideEnum
    executed_at: datetime
    size: Decimal
    price_usd: Decimal
    fee_usd: Decimal


@dataclass(frozen=True, slots=True)
class FundingVerdict:
    """What one reading of the account log proves about a round.

    Attributes:
        status: ``complete`` when nothing can follow any more, ``partial`` while the round is
            open or something is missing, ``unassigned`` when the bookings can't be given to
            this round alone or the log contradicts itself.
        reason: What keeps it from being complete, as a short code. Empty when it is.
        postings: The bookings that certainly belong to the round, oldest first. None when
            the log doesn't even prove that.
        executions: Every execution of the round's orders so far, oldest first. None when the
            log doesn't confirm them all.
    """

    status: FundingReadingStatus
    reason: str = ""
    postings: tuple[FundingPosting, ...] | None = None
    executions: tuple[RoundExecution, ...] | None = None

    @property
    def funding_usd(self) -> Decimal | None:
        """Add up the bookings.

        Returns:
            Signed USD, or None while nothing is booked or proven. Only a complete reading
            says zero without a booking, because another one can still follow before that.
        """
        if self.postings is None or (self.status != "complete" and not self.postings):
            return None
        return sum((posting.amount_usd for posting in self.postings), _NOTHING)


@dataclass(frozen=True, slots=True)
class RoundFunding:
    """One reading of Kraken's account log for one round.

    Attributes:
        round_public_id: Client order ID of the first opening order, which names the round.
        wallet_public_id: Wallet of the futures account.
        instrument: Contract, for example ``BTC-USD-PERP``.
        account_digest: Opaque name of the Kraken account that answered.
        verdict: What the log proves.
        covered_from: Start of the part of the log that was read.
        covered_until: End of the part of the log that was read.
        observed_at: Our clock before the first request of the reading.
    """

    round_public_id: str
    wallet_public_id: str
    instrument: str
    account_digest: str
    verdict: FundingVerdict
    covered_from: datetime
    covered_until: datetime
    observed_at: datetime

    def may_replace(self, earlier: RoundFunding) -> bool:
        """Report whether this reading is newer and nothing proven gets lost or changes.

        Args:
            earlier: The stored reading of the same round.

        Returns:
            False for an older reading, and after a complete one. True if this one shows that
            the log contradicts itself or the round, because the earlier sum only misleads
            then. Otherwise True if every earlier execution and booking is here with the same
            values.
        """
        known, found = earlier.verdict, self.verdict
        if known.status == "complete" or self.observed_at <= earlier.observed_at:
            return False
        if found.status == "unassigned":
            return True
        return set(known.executions or ()) <= set(found.executions or ()) and set(
            known.postings or ()
        ) <= set(found.postings or ())
