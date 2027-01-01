"""Funding of a futures keeper round, as Kraken booked it.

Kraken pays or charges funding while a perpetual position is open. The amounts here are its
own bookings from the account log, never an estimate from a rate. A positive amount is money
that we received.

A reading holds every booking of one round with Kraken's own ID and time, so the sum can
always be built again, and reading the same log twice counts nothing twice.
"""

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Final
from typing import Literal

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
class FundingVerdict:
    """What one reading of the account log proves about a round.

    Attributes:
        status: ``complete`` when nothing can follow any more, ``partial`` while the round is
            open or something is missing, ``unassigned`` when the bookings can't be given to
            this round alone.
        reason: What keeps it from being complete, as a short code. Empty when it is.
        postings: The bookings that certainly belong to the round, oldest first. None when
            the log doesn't even prove that.
    """

    status: FundingReadingStatus
    reason: str = ""
    postings: tuple[FundingPosting, ...] | None = None

    @property
    def funding_usd(self) -> Decimal | None:
        """Add up the bookings.

        Returns:
            Signed USD, zero when Kraken booked nothing, or None when nothing is proven.
        """
        if self.postings is None:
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
        """Report whether nothing that was proven earlier gets lost or changes.

        Args:
            earlier: The stored reading of the same round.

        Returns:
            True if every earlier booking is here with the same time and amount, and also
            when this reading shows that the bookings can't be given to the round at all.
        """
        known = earlier.verdict.postings
        if known is None or self.verdict.status == "unassigned":
            return True
        return set(known) <= set(self.verdict.postings or ())
