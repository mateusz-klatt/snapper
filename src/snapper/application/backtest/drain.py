"""Bound the ZMQ replay backlog and detect stalls between strategy updates."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from contextlib import suppress
from dataclasses import dataclass
from dataclasses import field

from snapper.application.backtest.cancel import CancelProbe


class BacktestReadinessTimeoutError(RuntimeError):
    """Strategy failed to ack the warmup handshake within the retry budget.

    Raised by ``ReplayPublisher.start()`` after exhausting
    ``WARMUP_MAX_RETRIES`` attempts. The message includes the topics that
    were retried so an operator can spot a misconfigured subscription set.
    """


class BacktestDrainTimeoutError(RuntimeError):
    """Replay made no strategy progress within the configured interval."""


@dataclass
class DrainCoordinator:
    """Coordinate candle acknowledgments and progress in one event loop.

    Acknowledgments free space as candles enter a time batch. Strategy
    progress also wakes the publisher while a wide batch is being processed.
    """

    published_count: int = 0
    processed_count: int = 0
    publishing_done: bool = False
    drained: asyncio.Event = field(default_factory=asyncio.Event)
    cancel_probe: CancelProbe | None = field(default=None, kw_only=True)
    _progress: asyncio.Event = field(default_factory=asyncio.Event, init=False)

    def on_publish(self) -> None:
        """Record one outbound candle from the publisher."""
        self.published_count += 1

    def on_processed(self) -> None:
        """Record one candle accepted by the strategy's time-batch buffer.

        When the publisher has already signalled ``mark_done_publishing()``
        and the processed counter catches up to the published counter, the
        ``drained`` event fires so the publisher can return cleanly.
        """
        self.processed_count += 1
        self.on_progress()
        if self.publishing_done and self.processed_count >= self.published_count:
            self.drained.set()

    def on_progress(self) -> None:
        """Wake the publisher after a candle is buffered or evaluated."""
        self._progress.set()

    @asynccontextmanager
    async def progress_timeout(self, timeout: float) -> AsyncIterator[None]:
        """Bound one interval without strategy progress.

        Args:
            timeout: Maximum idle time in seconds.

        Yields:
            Control to the operation being timed.

        Raises:
            BacktestDrainTimeoutError: When this operation exceeds its idle limit.
        """
        deadline = asyncio.timeout(timeout)
        try:
            async with deadline:
                yield
        except TimeoutError as exc:
            if not deadline.expired():
                raise
            raise BacktestDrainTimeoutError(
                f"drain timeout after {timeout}s without strategy progress: "
                f"published={self.published_count} processed={self.processed_count}"
            ) from exc

    async def wait_for_backlog(self, limit: int, timeout: float) -> None:
        """Wait for the backlog to reach the given limit, resetting on progress.

        Args:
            limit: Maximum outstanding candles allowed when this wait returns.
            timeout: Maximum idle time in seconds.
        """
        while self.published_count - self.processed_count > limit:
            self._progress.clear()
            try:
                async with self.progress_timeout(timeout):
                    await self._wait_for_progress()
            except BacktestDrainTimeoutError:
                if not self._progress.is_set():
                    raise

    async def _wait_for_progress(self) -> None:
        """Observe stored cancel requests even when no frames reach the strategy."""
        probe = self.cancel_probe
        if probe is None:
            await self._progress.wait()
            return
        while not self._progress.is_set():
            await probe.check()
            with suppress(TimeoutError):
                await asyncio.wait_for(self._progress.wait(), timeout=probe.cancel_poll_ms / 1000)

    def mark_done_publishing(self) -> None:
        """Signal that no further candles will be published.

        If the strategy has already caught up at this point, the drained
        event fires immediately. Otherwise it fires when ``on_processed``
        observes parity.
        """
        self.publishing_done = True
        if self.processed_count >= self.published_count:
            self.drained.set()
