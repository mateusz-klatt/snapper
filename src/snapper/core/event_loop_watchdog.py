"""End a process whose event loop has stopped, so that its supervisor restarts it.

A blocking call on the event loop thread freezes a service without an error: the
process stays alive, so neither Docker nor the process launcher restarts it. The
loop moves a deadline forward every few seconds. When it stops doing so, a thread
of the interpreter writes the stack of every Python thread to stderr and exits
with code 1. That thread is native code and needs no interpreter lock, so it also
works while Python itself is stuck.

Environment variable registered in :data:`ENV_VARS`:

- ``EVENT_LOOP_WATCHDOG_SECONDS`` (default ``120``, floor ``60``, ``0`` disables):
  how long the event loop may stand still before the process exits.
"""

import asyncio
import contextlib
import faulthandler
import logging
import math
import os
from collections.abc import AsyncGenerator
from collections.abc import Callable
from collections.abc import Coroutine
from functools import wraps
from typing import Any
from typing import Final

logger = logging.getLogger(__name__)

WATCHDOG_ENV_VAR: Final[str] = "EVENT_LOOP_WATCHDOG_SECONDS"
DEFAULT_WATCHDOG_SECONDS: Final[float] = 120.0
MIN_WATCHDOG_SECONDS: Final[float] = 60.0

ENV_VARS: Final[frozenset[str]] = frozenset({WATCHDOG_ENV_VAR})
"""Public allowlist of environment variables owned by the event loop watchdog."""

_REARMS_PER_TIMEOUT: Final = 10
_STDERR_FD: Final = 2


def resolve_watchdog_seconds(env_value: str | None) -> float:
    """Parse ``EVENT_LOOP_WATCHDOG_SECONDS`` with a floor and a safe default.

    Args:
        env_value: Raw environment value or ``None``.

    Returns:
        ``0.0`` when disabled, otherwise at least :data:`MIN_WATCHDOG_SECONDS`.
    """
    if env_value is None or not env_value.strip():
        return DEFAULT_WATCHDOG_SECONDS
    try:
        parsed = float(env_value)
    except ValueError:
        parsed = math.nan
    if not math.isfinite(parsed) or parsed < 0:
        logger.warning(
            "Invalid %s=%r; using default %.0fs",
            WATCHDOG_ENV_VAR,
            env_value,
            DEFAULT_WATCHDOG_SECONDS,
        )
        return DEFAULT_WATCHDOG_SECONDS
    return max(parsed, MIN_WATCHDOG_SECONDS) if parsed > 0 else 0.0


@contextlib.asynccontextmanager
async def event_loop_watchdog(timeout_s: float | None = None) -> AsyncGenerator[None]:
    """Exit the process if the running event loop stands still for too long.

    The interpreter has one such deadline, so a process uses one watchdog at a time.

    Args:
        timeout_s: Longest allowed standstill, ``0`` to disable. Read from the
            environment when omitted.

    Yields:
        Control to the watched service.
    """
    if timeout_s is None:
        timeout_s = resolve_watchdog_seconds(os.getenv(WATCHDOG_ENV_VAR))
    if timeout_s <= 0:
        yield
        return
    loop = asyncio.get_running_loop()
    stopped = False

    def move_deadline() -> None:
        """Move the deadline forward for as long as the event loop runs."""
        if not stopped:
            faulthandler.dump_traceback_later(timeout_s, exit=True, file=_STDERR_FD)
            loop.call_later(timeout_s / _REARMS_PER_TIMEOUT, move_deadline)

    move_deadline()
    try:
        yield
    finally:
        stopped = True
        faulthandler.cancel_dump_traceback_later()


def exits_when_loop_stops[**P, Result](
    function: Callable[P, Coroutine[Any, Any, Result]],
) -> Callable[P, Coroutine[Any, Any, Result]]:
    """Decorate a service's main coroutine function with the watchdog.

    Args:
        function: Coroutine function that runs for the life of the service.

    Returns:
        The same function, watched from its start until it returns.
    """

    @wraps(function)
    async def watched(*args: P.args, **kwargs: P.kwargs) -> Result:
        """Run the service under the watchdog."""
        async with event_loop_watchdog():
            return await function(*args, **kwargs)

    return watched
