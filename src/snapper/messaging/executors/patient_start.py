"""Let an executor wait for a venue that is away when it starts.

A venue can be away for minutes. An executor that gives up is started again, but after six
failed starts it stays parked until a person starts it. So the start itself waits and tries
again. It waits only for a venue that is away or busy. Every other error ends the start as
before, for example a refused key.

During the wait the executor has its ZMQ sockets with their subscriptions, and its client
with the HTTP connection. Commands that arrive stay in the socket, because the order
handler isn't running yet. There is no private stream, no open database transaction and no
database lock.

A start that takes longer than a minute counts as overdue. From then on the executor
reports an error and asks the trader to hold back new orders.
"""

import asyncio
import contextlib
import time
from collections.abc import Awaitable
from collections.abc import Callable
from itertools import chain
from itertools import repeat
from typing import Final

from loguru import logger

from snapper.infrastructure.exchanges.errors import VenueUnavailableError

START_GRACE_S: Final = 60.0
"""Time that a start may take before it counts as overdue."""

_PAUSES_S: Final = (5.0, 10.0, 20.0, 30.0)
"""Pauses between the tries. The last one repeats.

Every try stores what it read, so a long outage gets longer pauses."""

_LONGEST_PAUSE_S: Final = 600.0
"""Longest pause that a venue can ask for."""


class PatientStart:
    """One start of an executor, until it is ready or gives up."""

    def __init__(self) -> None:
        """Begin nothing yet."""
        self._over = asyncio.Event()
        self._began_at: float | None = None
        self._obstacle = ""

    def begin(self) -> None:
        """Begin a start. An earlier stop doesn't count for it."""
        self._over.clear()
        self._began_at = time.monotonic()
        self._obstacle = ""

    def end(self) -> None:
        """End the start, because the executor is ready or has given up."""
        self._began_at = None
        self._over.set()

    def stop(self) -> None:
        """End every wait at once, and let the start go no further."""
        self._over.set()

    @property
    def age_s(self) -> float:
        """Return how long the start has been going on.

        Returns:
            Seconds since it began, or 0 if none is going on.
        """
        return 0.0 if self._began_at is None else time.monotonic() - self._began_at

    @property
    def is_overdue(self) -> bool:
        """Report whether the start takes longer than it should.

        Returns:
            True from the end of the first minute until the executor is ready or gives up.
        """
        return self.age_s >= START_GRACE_S

    def describe(self) -> str:
        """Say how long the start has taken, and what it waits for if that is known.

        Returns:
            A short public text.
        """
        obstacle = f", venue away or busy ({self._obstacle})" if self._obstacle else ""
        return f"start not finished after {self.age_s:.0f}s{obstacle}"

    async def wait(self, seconds: float) -> bool:
        """Wait, but not longer than until the start ends or is stopped.

        Args:
            seconds: Time to wait.

        Returns:
            True if the start is still going on.
        """
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(seconds):
                await self._over.wait()
        return not self._over.is_set()

    async def repeat_while_away(self, step: Callable[[], Awaitable[None]], name: str) -> bool:
        """Carry out a step of the start, and repeat it while the venue is away.

        A stop can come while the step is running. The step is done then, but the start
        isn't to go on.

        Args:
            step: Asks the venue once. It has to clean up after itself when it fails.
            name: Name of the executor for the log.

        Returns:
            True if the step is done and the start goes on, False after a stop.

        Raises:
            Exception: Any error that doesn't say that the venue is away.
        """
        pauses = chain(_PAUSES_S, repeat(_PAUSES_S[-1]))
        while not self._over.is_set():
            try:
                await step()
            except VenueUnavailableError as away:
                self._note_obstacle(away.reason, name)
                asked_for = min(away.retry_after_s or 0.0, _LONGEST_PAUSE_S)
                await self.wait(max(next(pauses), asked_for))
            else:
                if self._obstacle:
                    logger.info("[{}] The venue answers again, the start goes on", name)
                return not self._over.is_set()
        return False

    async def report_when_overdue(self, report: Callable[[], Awaitable[float]]) -> None:
        """Report an overdue start again and again, until it ends.

        Args:
            report: Tells everybody once, and returns the seconds until the next report.
        """
        pause = START_GRACE_S
        while await self.wait(pause):
            pause = await report()

    def _note_obstacle(self, reason: str, name: str) -> None:
        """Keep the reason for the report, and log it once."""
        if reason != self._obstacle:
            self._obstacle = reason
            logger.warning(
                "[{}] The venue is away or busy ({}). The start waits and tries again", name, reason
            )
