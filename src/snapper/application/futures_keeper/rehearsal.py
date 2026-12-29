"""A Kraken for ``dry_run`` that executes every order at the last real price.

Everything that can be read comes from the real Kraken, so a rehearsal notices a missing
reply, an old price or a clock that is wrong. Only the position and the orders are played.
"""

from collections.abc import Callable
from collections.abc import Collection
from dataclasses import replace
from datetime import datetime
from decimal import Decimal
from typing import Final

from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import EMPTY
from snapper.core.futures_target_keeper import KeeperAccount
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper_venue import NO_REPLY
from snapper.core.futures_target_keeper_venue import KeeperAnswer
from snapper.core.futures_target_keeper_venue import KeeperVenue
from snapper.core.futures_target_keeper_venue import KeeperVenueError

REHEARSAL_EQUITY_USD: Final[Decimal] = Decimal(1000)
"""Value of the played account. The real one may be empty while we only rehearse."""


class RehearsalVenue:
    """Plays position and orders on top of the real readings."""

    def __init__(self, kraken: KeeperVenue, held: Callable[[str], Decimal]) -> None:
        """Remember where the real numbers and the played position come from.

        Args:
            kraken: The real venue. It never gets an order from here.
            held: Returns the played position in a contract, below zero for a short one. It
                comes from the records, so it survives a restart.
        """
        self._kraken = kraken
        self._held = held

    async def read_position(self, instrument: str) -> KeeperPosition:
        """Read the clocks from Kraken and show the played position.

        Args:
            instrument: Canonical name of the contract.

        Returns:
            The played position.
        """
        position = await self._kraken.read_position(instrument)
        return replace(position, size=self._held(instrument))

    async def read_account(self, instrument: str) -> KeeperAccount:
        """Read the price from Kraken and show a played account without open orders.

        Args:
            instrument: Canonical name of the contract.

        Returns:
            Real price and times, played amounts.
        """
        account = await self._kraken.read_account(instrument)
        return replace(account, open_orders=0, equity_usd=REHEARSAL_EQUITY_USD)

    async def read_fills(self, orders: Collection[KeeperOrder]) -> tuple[KeeperRecord, ...]:
        """Return no fills, because every played order is answered at once.

        Args:
            orders: Orders whose fills are wanted.

        Returns:
            Nothing.
        """
        return ()

    async def reconcile_closings(
        self, closings: Collection[KeeperRecord]
    ) -> tuple[KeeperRecord, ...]:
        """Return no extra outcomes, because every played close is answered at once.

        Args:
            closings: Unanswered closing ``SENT`` records.

        Returns:
            Nothing.
        """
        _ = closings
        return ()

    async def read_account_uid(self) -> str:
        """Delegate key-account verification to the real venue.

        Returns:
            Canonical Kraken Futures native account UUID belonging to the signing key.
        """
        return await self._kraken.read_account_uid()

    async def send(
        self, record: KeeperRecord, *, expires_at: datetime | None = None
    ) -> KeeperAnswer:
        """Execute an order at Kraken's last price.

        Args:
            record: The ``sent`` record of the order.
            expires_at: Ignored in rehearsal mode.

        Returns:
            The execution, or no reply if the price could not be read.
        """
        _ = expires_at
        order = record.order
        try:
            account = await self._kraken.read_account(order.scope.instrument)
        except KeeperVenueError:
            return KeeperAnswer(None, NO_REPLY)
        size = record.size
        if order.purpose == "close":
            size = min(size, abs(self._held(order.scope.instrument)))
        answer = replace(
            record,
            event=ACCEPTED if size else EMPTY,
            size=size,
            happened_at=account.read_at,
            price=account.last_price,
            reason="",
            ends_at=None,
        )
        return KeeperAnswer(answer)
