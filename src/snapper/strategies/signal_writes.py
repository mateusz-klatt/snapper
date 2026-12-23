"""Give a strategy's signal writes a time limit that also holds when a cleanup hangs.

Cancelling a write that waits for a dead database connection doesn't end it. The
write first rolls back and returns the connection, and that can hang on the same
connection. ``asyncio.timeout`` and ``asyncio.wait_for`` wait for this cleanup, so
the bus loop would still stand. Therefore each write runs as a task of its own.
A strategy that has waited long enough cancels the task, leaves it behind and
goes on.
"""

import asyncio
import logging
import time
from collections.abc import Coroutine
from datetime import UTC
from datetime import datetime
from typing import Final

logger = logging.getLogger(__name__)

WRITE_TIMEOUT_SECONDS: Final[float] = 10.0
"""Longest time a strategy waits for one signal write."""

STOP_GRACE_SECONDS: Final[float] = 1.0
"""Longest time a stopping strategy waits for the cleanup of its cancelled writes."""

HUNG_REPORT_SECONDS: Final[float] = 7200.0
"""How long a strategy reports its last hung write when none succeeds afterwards.

The next signal can be days away, and the write is over. A strategy that warned all
that time would never close its other alerts, because that takes healthy heartbeats.
"""


class SignalWrites:
    """Limit the signal writes of one strategy and remember when one has hung."""

    def __init__(self, strategy_name: str) -> None:
        """Start without a hung write.

        Args:
            strategy_name: Name of the strategy in log messages.
        """
        self._hung_reason: str | None = None
        self._last_hung_at = 0.0
        self._strategy_name = strategy_name

    @property
    def hung_reason(self) -> str | None:
        """Say that a write ran out of time.

        Returns:
            A sentence with the time of the first such write, or ``None`` once a
            later one has succeeded or none has hung for ``HUNG_REPORT_SECONDS``.
        """
        if time.monotonic() - self._last_hung_at >= HUNG_REPORT_SECONDS:
            return None
        return self._hung_reason

    async def run(self, write: Coroutine[object, object, str], signal_id: str) -> str:
        """Wait for one write, but never longer than the time limit.

        Args:
            write: The write, which returns the stored public ID or an empty string.
            signal_id: Public ID of the signal in log messages.

        Returns:
            The result of the write, or an empty string when it ran out of time.
        """
        task = asyncio.create_task(write)
        try:
            done, _ = await asyncio.wait({task}, timeout=WRITE_TIMEOUT_SECONDS)
        except asyncio.CancelledError:
            self._leave_behind(task)
            raise
        if not done:
            self._leave_behind(task)
            self._report_hung(signal_id)
            return ""
        stored_id = task.result()
        if stored_id:
            self._hung_reason = None
        return stored_id

    async def settle(self) -> None:
        """Give this strategy's cancelled writes a moment to clean up.

        A healthy cleanup ends within it. One that hangs stays behind.
        """
        own = {task for task, owner in _left_behind.items() if owner is self}
        if own:
            await asyncio.wait(own, timeout=STOP_GRACE_SECONDS)

    def _report_hung(self, signal_id: str) -> None:
        """Log a write that ran out of time and keep the first one for the heartbeat.

        Args:
            signal_id: Public ID of the signal.
        """
        logger.error(
            f"Strategy {self._strategy_name}: signal {signal_id} was not stored within "
            f"{WRITE_TIMEOUT_SECONDS:.0f} s; it may still reach the database"
        )
        if self.hung_reason is None:
            self._hung_reason = (
                f"signal write hung at {datetime.now(UTC):%Y-%m-%d %H:%M:%S} UTC, "
                "none has succeeded since"
            )
        self._last_hung_at = time.monotonic()

    def _leave_behind(self, task: asyncio.Task[str]) -> None:
        """Cancel a write without waiting for its cleanup.

        Args:
            task: The unfinished write.
        """
        _left_behind[task] = self
        task.add_done_callback(self._consume)
        task.cancel()

    def _consume(self, task: asyncio.Task[str]) -> None:
        """Forget a finished write and read its outcome, which nobody waits for.

        Args:
            task: The finished write.
        """
        del _left_behind[task]
        if not task.cancelled() and (error := task.exception()) is not None:
            logger.warning(
                f"Strategy {self._strategy_name}: cancelled signal write ended with {error!r}"
            )


_left_behind: Final[dict[asyncio.Task[str], SignalWrites]] = {}
"""Cancelled writes of this process that haven't ended yet, with their owners.

The event loop holds only weak references to its tasks, and such a write can
outlive the strategy that started it.
"""
