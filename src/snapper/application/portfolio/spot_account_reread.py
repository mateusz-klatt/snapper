"""Wake the regular Spot observer after a reservation blocks its cash proof."""

import asyncio
from collections.abc import Awaitable
from collections.abc import Callable
from dataclasses import dataclass

_REREAD_COOLDOWN_S = 15.0
_RESERVATION_RECHECK_S = 5.0


@dataclass(slots=True)
class SpotAccountReread:
    """Check the previous cash capture's blockers in the regular observer.

    A fresh account observation supersedes the last reservation refusal.
    The readiness probe reads committed local evidence and makes no venue call.
    """

    _is_ready: Callable[[], Awaitable[bool | None]] | None = None
    _earliest_reread: float = 0.0

    def begin_poll(self) -> None:
        """Discard the refusal superseded by the new account observation."""
        self._is_ready = None

    def blocked_on_reservation(self, is_ready: Callable[[], Awaitable[bool | None]]) -> None:
        """Record the readiness check for this capture's reservation refusal.

        Args:
            is_ready: Return True when a blocking fill has closed and the wallet has no remaining
                reservation, False while waiting for proof, or None when the check is unavailable.
        """
        self._is_ready = is_ready

    async def wait(self, delay: float) -> None:
        """Wait for the next regular poll or one cooldown-limited fresh reread.

        Args:
            delay: Seconds until the regular account observer would poll again.
        """
        is_ready = self._is_ready
        if is_ready is None:
            await asyncio.sleep(delay)
            return
        clock = asyncio.get_running_loop().time
        deadline = clock() + delay
        while (remaining := deadline - clock()) > 0:
            try:
                async with asyncio.timeout(min(_RESERVATION_RECHECK_S, remaining)):
                    ready = await is_ready()
            except TimeoutError:
                break
            now = clock()
            if ready is True and self._earliest_reread <= now < deadline:
                self._earliest_reread = now + _REREAD_COOLDOWN_S
                return
            if ready is None:
                break
            if now < deadline:
                await asyncio.sleep(min(_RESERVATION_RECHECK_S, deadline - now))
        remaining = deadline - clock()
        if remaining > 0:
            await asyncio.sleep(remaining)
