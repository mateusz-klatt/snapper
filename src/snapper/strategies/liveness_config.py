"""Environment contract for strategy stall detection and the liveness file.

Kept free of strategy imports so :mod:`snapper.config.env_contract` can
import :data:`ENV_VARS` without pulling the strategy runtime (and its
settings back-import) into the bootstrap import graph.

Two settings, both read once per use from the process environment:

- ``STRATEGY_STALL_TIMEOUT_SECONDS`` (default 300): a running strategy
  that subscribes to market topics receives a frame at least every
  feed-heartbeat interval (about one second). When its listen loop sees
  no bus frame at all for this long, the process wrapper fails the
  strategy so the launcher watchdog restarts it with fresh sockets. ``0``
  disables stall detection. Values below
  :data:`MIN_STALL_TIMEOUT_SECONDS` are raised to that floor so a typo
  cannot turn ordinary feed jitter into a restart storm; unparseable or
  negative values fall back to the default.
- ``STRATEGIES_LIVENESS_FILE`` (default
  ``/tmp/snapper-strategies-liveness.json``): where the strategies
  engine writes its liveness snapshot for the container healthcheck.
"""

import os
from typing import Final

DEFAULT_STALL_TIMEOUT_SECONDS: Final[float] = 300.0
MIN_STALL_TIMEOUT_SECONDS: Final[float] = 60.0
DEFAULT_LIVENESS_FILE: Final[str] = "/tmp/snapper-strategies-liveness.json"

STALL_TIMEOUT_ENV_VAR: Final[str] = "STRATEGY_STALL_TIMEOUT_SECONDS"
LIVENESS_FILE_ENV_VAR: Final[str] = "STRATEGIES_LIVENESS_FILE"

ENV_VARS: Final[frozenset[str]] = frozenset({STALL_TIMEOUT_ENV_VAR, LIVENESS_FILE_ENV_VAR})
"""Public allowlist of environment variables owned by strategy liveness."""


def resolve_stall_timeout(env_value: str | None) -> float:
    """Parse the stall timeout, defaulting bad input and flooring low values.

    Args:
        env_value: Raw environment value, or ``None`` when unset.

    Returns:
        ``0.0`` when stall detection is disabled, otherwise a timeout in
        seconds of at least :data:`MIN_STALL_TIMEOUT_SECONDS`.
    """
    if env_value is None:
        return DEFAULT_STALL_TIMEOUT_SECONDS
    try:
        parsed = float(env_value)
    except ValueError:
        return DEFAULT_STALL_TIMEOUT_SECONDS
    if parsed == 0:
        return 0.0
    if not parsed > 0:
        return DEFAULT_STALL_TIMEOUT_SECONDS
    return max(parsed, MIN_STALL_TIMEOUT_SECONDS)


def stall_timeout_from_env() -> float:
    """Return the configured stall timeout from the process environment.

    Returns:
        The resolved timeout, ``0.0`` when detection is disabled.
    """
    return resolve_stall_timeout(os.getenv(STALL_TIMEOUT_ENV_VAR))


def liveness_file_from_env() -> str:
    """Return the liveness file path from the process environment.

    Returns:
        The configured path, or :data:`DEFAULT_LIVENESS_FILE` when unset
        or blank.
    """
    return os.getenv(LIVENESS_FILE_ENV_VAR, "").strip() or DEFAULT_LIVENESS_FILE
