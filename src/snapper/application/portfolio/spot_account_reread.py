"""Wake the regular Spot observer after a reservation blocks its cash proof."""

import asyncio
from dataclasses import dataclass
from dataclasses import field

_REREAD_COOLDOWN_S = 15.0


@dataclass(slots=True)
class SpotAccountReread:
    """Coalesce the two signals in the executor that owns the account poll.

    A closure can commit before the refused capture returns from the database.
    Keep the event through the whole poll so that either arrival order works.
    A fresh regular poll supersedes both signals from the preceding cycle.
    """

    _settled: asyncio.Event = field(default_factory=asyncio.Event)
    _blocked: bool = False
    _earliest_reread: float = 0.0

    def begin_poll(self) -> None:
        """Discard the signals superseded by the new account observation."""
        self._blocked = False
        self._settled.clear()

    def blocked_on_reservation(self) -> None:
        """Remember that the current cash capture was refused at the reservation check."""
        self._blocked = True

    def last_reservation_committed(self) -> None:
        """Record that the wallet writer committed its final filled reservation closure."""
        self._settled.set()

    async def wait(self, delay: float) -> None:
        """Wait for the next regular poll or one cooldown-limited fresh reread.

        Args:
            delay: Seconds until the regular account observer would poll again.
        """
        if not self._blocked:
            await asyncio.sleep(delay)
            return
        clock = asyncio.get_running_loop().time
        try:
            async with asyncio.timeout(delay):
                await self._settled.wait()
                remaining = self._earliest_reread - clock()
                if remaining > 0:
                    await asyncio.sleep(remaining)
        except TimeoutError:
            return
        self._earliest_reread = clock() + _REREAD_COOLDOWN_S
