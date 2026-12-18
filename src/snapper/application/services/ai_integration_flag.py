"""Gate for the ``ai_integration_enabled`` setting.

Every surface that serves AI clients asks the same question through
:func:`ai_integration_enabled`: the ``/api/mcp`` sub-app, the delegate,
researcher and OAuth routes, and the public feature-flag endpoint.

The gate compares the stored string and does not parse it. The general settings
cache holds whatever the last writer passed in, so a disable sent as the text
``false`` stayed truthy there until the next restart. A missing row keeps the
documented default, which is on. A stored row opens the gate only with an
unencrypted ``true``. A failed read, and one slower than
:data:`READ_TIMEOUT_SECONDS`, closes it.
"""

import asyncio
import time
from collections.abc import Awaitable
from collections.abc import Callable
from typing import Final
from typing import Protocol

from loguru import logger

AI_INTEGRATION_FLAG_KEY: Final[str] = "ai_integration_enabled"
"""Setting that opens or closes every AI surface."""

CACHE_SECONDS: Final[float] = 5.0
"""How long one answer is reused, and so the longest another worker lags a change."""

READ_TIMEOUT_SECONDS: Final[float] = 2.0
"""Longest wait for the database before the gate closes."""

_ENABLED_ROW: Final[tuple[str, bool]] = ("true", False)

type SettingRowReader = Callable[[str], Awaitable[tuple[str, bool] | None]]
"""Reads ``(value, is_encrypted)`` of a setting's active row, or ``None``."""


class AiIntegrationFlagSource(Protocol):
    """Settings service surface the gate depends on."""

    async def ai_integration_enabled(self) -> bool:
        """Return whether the AI surfaces may serve requests.

        Returns:
            ``True`` while the gate is open.
        """
        ...


class AiIntegrationFlag:
    """Caches the gate's answer briefly and closes it when the read fails.

    A refusal caused by a failed read is cached like any other answer, so an
    unreachable database is asked once per window and not once per request.
    """

    def __init__(
        self, read_row: SettingRowReader, clock: Callable[[], float] = time.monotonic
    ) -> None:
        """Store the row reader and the clock that ages the cached answer.

        Args:
            read_row: Reads the active settings row straight from the database.
            clock: Monotonic time source in seconds.
        """
        self._read_row = read_row
        self._clock = clock
        self._lock = asyncio.Lock()
        self._answer: bool | None = None
        self._expires_at = 0.0
        self._generation = 0

    def invalidate(self) -> None:
        """Drop the cached answer, including one a running read is about to store."""
        self._generation += 1
        self._answer = None

    async def enabled(self) -> bool:
        """Return the cached answer, or refresh it with a single database read.

        Returns:
            ``True`` when no row is stored or the row holds the exact text ``true``.
        """
        cached = self._cached()
        if cached is not None:
            return cached
        async with self._lock:
            cached = self._cached()
            if cached is not None:
                return cached
            generation = self._generation
            answer = await self._read()
            if generation == self._generation:
                self._answer = answer
                self._expires_at = self._clock() + CACHE_SECONDS
            return answer

    def _cached(self) -> bool | None:
        """Return the stored answer while it is fresh."""
        return self._answer if self._clock() < self._expires_at else None

    async def _read(self) -> bool:
        """Read the row within the time limit; any failure is a refusal."""
        try:
            async with asyncio.timeout(READ_TIMEOUT_SECONDS):
                row = await self._read_row(AI_INTEGRATION_FLAG_KEY)
        except Exception as exc:
            logger.error(
                f"Reading '{AI_INTEGRATION_FLAG_KEY}' failed ({type(exc).__name__}); "
                "AI integration stays closed"
            )
            return False
        return row is None or row == _ENABLED_ROW


async def ai_integration_enabled(source: AiIntegrationFlagSource | None) -> bool:
    """Return whether AI surfaces may serve, treating an unready service as closed.

    Args:
        source: The settings service, or ``None`` before startup has wired it.

    Returns:
        The gate's answer; ``False`` without a settings service.
    """
    return source is not None and await source.ai_integration_enabled()
