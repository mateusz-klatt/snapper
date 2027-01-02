"""What the futures target keeper needs from Kraken.

The loop reads Kraken's numbers and sends its orders only through :class:`KeeperVenue`. One
implementation talks to Kraken. Another one plays Kraken in memory, for ``dry_run``.

Two rules hold for every implementation:

- A reading is complete or it fails. A missing or strange value raises
  :class:`KeeperVenueError`. It never turns into zero or into an empty list, because that
  would look like a flat account.
- An answer to an order is certain or it is missing. Nothing may count as "not executed"
  unless Kraken's reply rules an execution out. After a timeout, a broken reply or an
  unknown word nobody knows what happened, so the answer has no record.
"""

from collections.abc import Callable
from collections.abc import Collection
from collections.abc import Coroutine
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Final
from typing import Protocol
from typing import runtime_checkable

from loguru import logger

from snapper.core.futures_target_keeper import MAX_PRICE_AGE
from snapper.core.futures_target_keeper import SEND_WINDOW
from snapper.core.futures_target_keeper import KeeperAccount
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperRecord

NO_REPLY: Final[str] = "no_reply"
"""Kraken's reply didn't arrive, so the order may have been executed."""

UNCLEAR_REPLY: Final[str] = "unclear_reply"
"""Kraken replied, but the reply doesn't say what became of the order."""

ID_IN_USE: Final[str] = "id_in_use"
"""Kraken already knows an order with this ID, so it may have been sent before."""

REDUCE_ONLY_IGNORED: Final[str] = "reduce_only_ignored"
"""A closing order was executed, but Kraken doesn't confirm that it could only reduce."""


MANUAL_DISPATCH_REFUSED: Final[str] = "manual_dispatch_refused"
"""The keeper withheld a manual attempt because its authority changed or was unavailable."""


class KeeperVenueError(Exception):
    """Kraken's numbers could not be read.

    The text names the request and what is wrong with the reply. It never quotes the reply,
    because that contains balances.
    """


@dataclass(frozen=True, slots=True)
class KeeperAnswer:
    """What is known about an order after it was sent.

    Attributes:
        record: Record to store, or None if nobody knows what became of the order.
        problem: One of the codes above if the owner has to know about it, else None.
    """

    record: KeeperRecord | None
    problem: str | None = None


@dataclass(frozen=True, slots=True)
class OpeningEvidence:
    """Clocks used for one live opening, including missing reads in a stopped decision."""

    pass_started_at: datetime
    position_at: datetime | None
    mark_at: datetime | None
    account_at: datetime | None
    ticker_at: datetime | None
    price_at: datetime | None = None
    request_expires_at: datetime | None = None

    @property
    def valid_until(self) -> datetime:
        """Derive the send cutoff from the oldest observation.

        Returns:
            The absolute time after which no POST may leave.
        """
        reads = (self.position_at, self.mark_at, self.account_at, self.ticker_at)
        observation_limit = (
            min((at for at in reads if at is not None), default=self.pass_started_at) + SEND_WINDOW
        )
        price_limits = (
            at + MAX_PRICE_AGE for at in (self.price_at, self.mark_at) if at is not None
        )
        expiry = self.request_expires_at or observation_limit
        return min((observation_limit, expiry, *price_limits))

    def log(self, now: datetime, action: str) -> None:
        """Log ages in seconds without quoting venue values or account information.

        Args:
            now: Clock of the stop or POST.
            action: Description of the stop or POST being logged.
        """
        reads = (self.position_at, self.mark_at, self.account_at, self.ticker_at)
        ages = ["unread" if at is None else f"{(now - at).total_seconds():.3f}" for at in reads]
        logger.info(
            "Futures keeper opening {}: position_age_s={} mark_age_s={} account_age_s={} "
            "ticker_age_s={} pass_elapsed_s={:.3f}",
            action,
            *ages,
            (now - self.pass_started_at).total_seconds(),
        )


@runtime_checkable
class KeeperWalletPositionReader(Protocol):
    """Optional single-request snapshot for a wallet with no closes to perform."""

    async def read_positions(self) -> dict[str, KeeperPosition]:
        """Read both keeper contracts from one venue request.

        Returns:
            The position of each contract in the common snapshot.
        """


class KeeperVenue(Protocol):
    """Kraken, as far as the target keeper needs it."""

    async def read_position(self, instrument: str) -> KeeperPosition:
        """Read the position in one contract.

        Args:
            instrument: Canonical name of the contract.

        Returns:
            The position, with size zero if Kraken shows none. ``repeats`` is always 1,
            because only the loop knows what it saw before.
        """

    async def read_account(self, instrument: str) -> KeeperAccount:
        """Read what only an opening order has to know.

        Args:
            instrument: Canonical name of the contract.

        Returns:
            Open orders, value of the account and last price.
        """

    async def read_mark(self, instrument: str) -> tuple[Decimal, datetime] | None:
        """Read the mark and its observation time from the public ticker.

        Args:
            instrument: Canonical name of the contract.

        Returns:
            Valid mark and observation time, or ``None`` for unavailable evidence.
        """

    async def read_fills(self, orders: Collection[KeeperOrder]) -> tuple[KeeperRecord, ...]:
        """Look for executions of some orders in Kraken's list of fills.

        Args:
            orders: Orders whose fills are wanted.

        Returns:
            One record for each fill, without a fee if Kraken doesn't name one. No record
            is no proof that nothing was executed, because the list may be late.
        """

    async def send(
        self, record: KeeperRecord, *, evidence: OpeningEvidence | None = None
    ) -> KeeperAnswer:
        """Send one live order and wait for Kraken's reply.

        Every problem on the way ends in the answer, never in an exception. The caller has
        already stored the record of an opening order.

        Args:
            record: The ``sent`` record of the order.
            evidence: Live opening clocks and absolute expiry, absent for closes.

        Returns:
            What Kraken did with the order, as far as that is certain.
        """


type KeeperDispatchCheck = Callable[[], Coroutine[None, None, bool]]


@runtime_checkable
class KeeperGuardedVenue(Protocol):
    """A venue able to revalidate durable authority immediately before each attempt."""

    async def send_guarded(
        self,
        record: KeeperRecord,
        authorize: KeeperDispatchCheck,
        *,
        evidence: OpeningEvidence | None,
    ) -> KeeperAnswer:
        """Send a manual order only after authorizing each native transport attempt.

        Args:
            record: The keeper's journal record for the order to send.
            authorize: Callback validating durable authority immediately before a send.
            evidence: Opening-read evidence and deadlines, if applicable.

        Returns:
            The known result of the guarded attempt.
        """
