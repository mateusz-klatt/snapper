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

from collections.abc import Collection
from dataclasses import dataclass
from datetime import datetime
from typing import Final
from typing import Protocol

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

    async def read_fills(self, orders: Collection[KeeperOrder]) -> tuple[KeeperRecord, ...]:
        """Look for executions of some orders in Kraken's list of fills.

        Args:
            orders: Orders whose fills are wanted.

        Returns:
            One record for each fill, without a fee if Kraken doesn't name one. No record
            is no proof that nothing was executed, because the list may be late.
        """

    async def reconcile_closings(
        self, closings: Collection[KeeperRecord]
    ) -> tuple[KeeperRecord, ...]:
        """Seek exact terminal venue evidence for unanswered closing orders.

        Returns fill records when executions are found, or ``EMPTY`` records only when
        Kraken reports explicit terminal zero-fill status or authoritative absence after
        the order's venue-enforced deadline with complete fill-history coverage. Never
        invents absence on error, ambiguity, or truncated fill history.

        Args:
            closings: Unanswered closing ``SENT`` records to reconcile.

        Returns:
            Terminal fill or ``EMPTY`` records proven by Kraken.
        """

    async def read_account_uid(self) -> str:
        """Verify the loaded API key directly with Kraken and return its native account UID.

        Returns:
            Canonical Kraken Futures native account UUID belonging to the signing key.
        """

    async def send(
        self, record: KeeperRecord, *, expires_at: datetime | None = None
    ) -> KeeperAnswer:
        """Send one live order and wait for Kraken's reply.

        Every problem on the way ends in the answer, never in an exception. The caller has
        already stored the record of an opening order.

        Args:
            record: The ``sent`` record of the order.
            expires_at: Optional hard request expiry clamping an opening order's venue deadline.

        Returns:
            What Kraken did with the order, as far as that is certain.
        """
