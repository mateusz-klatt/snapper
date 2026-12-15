"""Strategies-engine liveness snapshot, container healthcheck, and stall timeout contract.

Kept strictly on Python's standard library so both :mod:`snapper.config.env_contract`
and the container healthcheck command can import this module without pulling the
strategy runtime, SQLAlchemy, or FastAPI into memory.

Environment variables registered in :data:`ENV_VARS`:

- ``STRATEGIES_LIVENESS_FILE`` (default ``/run/snapper/strategies-liveness.json``):
  atomic JSON heartbeat file updated on every strategies-engine summary tick.
- ``STRATEGIES_LIVENESS_MAX_AGE_SECONDS`` (default ``60``, floor ``30``):
  maximum age of the liveness snapshot before the container healthcheck returns
  exit code ``1``.
- ``STRATEGY_STALL_TIMEOUT_SECONDS`` (default ``300``, floor ``60``, ``0`` disables):
  maximum silence on a live market-subscribed strategy's ZMQ subscriber loop before
  it reconnects its subscriber socket in place and before the container healthcheck
  flags a stuck live-market strategy.
"""

import json
import logging
import math
import os
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Final
from typing import TypeGuard

logger = logging.getLogger(__name__)

DEFAULT_LIVENESS_FILE: Final[str] = "/run/snapper/strategies-liveness.json"
DEFAULT_LIVENESS_MAX_AGE_SECONDS: Final[float] = 60.0
MIN_LIVENESS_MAX_AGE_SECONDS: Final[float] = 30.0
DEFAULT_STALL_TIMEOUT_SECONDS: Final[float] = 300.0
MIN_STALL_TIMEOUT_SECONDS: Final[float] = 60.0

LIVENESS_FILE_ENV_VAR: Final[str] = "STRATEGIES_LIVENESS_FILE"
LIVENESS_MAX_AGE_ENV_VAR: Final[str] = "STRATEGIES_LIVENESS_MAX_AGE_SECONDS"
STALL_TIMEOUT_ENV_VAR: Final[str] = "STRATEGY_STALL_TIMEOUT_SECONDS"

ENV_VARS: Final[frozenset[str]] = frozenset(
    {LIVENESS_FILE_ENV_VAR, LIVENESS_MAX_AGE_ENV_VAR, STALL_TIMEOUT_ENV_VAR}
)
"""Public allowlist of environment variables owned by strategies liveness."""


@dataclass(frozen=True, slots=True)
class StrategiesLivenessSnapshot:
    """Point-in-time liveness snapshot written by the strategies engine."""

    updated_at: float
    last_summary_ok_at: float | None
    summary_ok: bool
    publisher_attached: bool
    summary_consecutive_failures: int
    running_strategies: int
    max_live_strategy_silence_seconds: float | None = None


@dataclass(frozen=True, slots=True)
class _ParsedLiveness:
    """Validated liveness fields decoded from disk."""

    updated_at: float
    last_summary_ok_at: float | None
    summary_ok: bool
    publisher_attached: bool
    max_live_strategy_silence_seconds: float | None


def resolve_liveness_file(env_value: str | None) -> Path:
    """Resolve the liveness snapshot file path, defaulting when unset or blank.

    Args:
        env_value: Raw ``STRATEGIES_LIVENESS_FILE`` value or ``None``.

    Returns:
        Resolved path for the strategies liveness snapshot file.
    """
    stripped = (env_value or "").strip()
    return Path(stripped) if stripped else Path(DEFAULT_LIVENESS_FILE)


def liveness_file_from_env() -> Path:
    """Read the liveness file path from the process environment.

    Returns:
        Configured liveness path or :data:`DEFAULT_LIVENESS_FILE`.
    """
    return resolve_liveness_file(os.getenv(LIVENESS_FILE_ENV_VAR))


def resolve_liveness_max_age(env_value: str | None) -> float:
    """Parse ``STRATEGIES_LIVENESS_MAX_AGE_SECONDS`` with floor and safe default.

    Args:
        env_value: Raw environment value or ``None``.

    Returns:
        Max age in seconds, clamped to at least :data:`MIN_LIVENESS_MAX_AGE_SECONDS`.
    """
    if env_value is None:
        return DEFAULT_LIVENESS_MAX_AGE_SECONDS
    try:
        parsed = float(env_value)
    except ValueError:
        logger.warning(
            "Invalid %s=%r; using default %.0fs",
            LIVENESS_MAX_AGE_ENV_VAR,
            env_value,
            DEFAULT_LIVENESS_MAX_AGE_SECONDS,
        )
        return DEFAULT_LIVENESS_MAX_AGE_SECONDS
    if not math.isfinite(parsed) or parsed <= 0.0:
        logger.warning(
            "Non-positive %s=%r; using default %.0fs",
            LIVENESS_MAX_AGE_ENV_VAR,
            env_value,
            DEFAULT_LIVENESS_MAX_AGE_SECONDS,
        )
        return DEFAULT_LIVENESS_MAX_AGE_SECONDS
    return max(parsed, MIN_LIVENESS_MAX_AGE_SECONDS)


def liveness_max_age_from_env() -> float:
    """Read the liveness max-age threshold from the process environment.

    Returns:
        Max age in seconds.
    """
    return resolve_liveness_max_age(os.getenv(LIVENESS_MAX_AGE_ENV_VAR))


def resolve_stall_timeout(env_value: str | None) -> float:
    """Parse ``STRATEGY_STALL_TIMEOUT_SECONDS`` with floor, disable, and safe default.

    Args:
        env_value: Raw environment value or ``None``.

    Returns:
        ``0.0`` when disabled, otherwise at least :data:`MIN_STALL_TIMEOUT_SECONDS`.
    """
    if env_value is None:
        return DEFAULT_STALL_TIMEOUT_SECONDS
    try:
        parsed = float(env_value)
    except ValueError:
        logger.warning(
            "Invalid %s=%r; using default %.0fs",
            STALL_TIMEOUT_ENV_VAR,
            env_value,
            DEFAULT_STALL_TIMEOUT_SECONDS,
        )
        return DEFAULT_STALL_TIMEOUT_SECONDS
    if not math.isfinite(parsed) or parsed < 0.0:
        logger.warning(
            "Invalid negative/non-finite %s=%r; using default %.0fs",
            STALL_TIMEOUT_ENV_VAR,
            env_value,
            DEFAULT_STALL_TIMEOUT_SECONDS,
        )
        return DEFAULT_STALL_TIMEOUT_SECONDS
    if math.isclose(parsed, 0.0, abs_tol=1e-9):
        return 0.0
    return max(parsed, MIN_STALL_TIMEOUT_SECONDS)


def stall_timeout_from_env() -> float:
    """Read the strategy subscriber stall timeout from the process environment.

    Returns:
        Timeout in seconds, or ``0.0`` when disabled.
    """
    return resolve_stall_timeout(os.getenv(STALL_TIMEOUT_ENV_VAR))


def write_liveness_snapshot(
    path: Path,
    snapshot: StrategiesLivenessSnapshot,
    *,
    log_error: bool = True,
) -> bool:
    """Atomically persist one strategies-engine liveness snapshot.

    Writes to a sibling temporary file and replaces the target path so a
    concurrent Docker healthcheck never observes a half-written JSON file.

    Args:
        path: Target liveness JSON file path.
        snapshot: Current liveness state.
        log_error: Whether to log an ``OSError`` failure at warning level.

    Returns:
        ``True`` on success, ``False`` if the filesystem write failed.
    """
    payload = json.dumps(
        {
            "updated_at": snapshot.updated_at,
            "last_summary_ok_at": snapshot.last_summary_ok_at,
            "summary_ok": snapshot.summary_ok,
            "publisher_attached": snapshot.publisher_attached,
            "summary_consecutive_failures": snapshot.summary_consecutive_failures,
            "running_strategies": snapshot.running_strategies,
            "max_live_strategy_silence_seconds": snapshot.max_live_strategy_silence_seconds,
        },
        sort_keys=True,
    )
    tmp_path = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        tmp_path.write_text(payload, encoding="utf-8")
        os.replace(tmp_path, path)
    except OSError as exc:
        if log_error:
            logger.warning("Strategies liveness snapshot write failed at %s: %s", path, exc)
        return False
    return True


def remove_liveness_file(path: Path) -> None:
    """Remove the liveness snapshot file during engine teardown, fail-soft.

    Args:
        path: Liveness file path to remove if present.
    """
    try:
        path.unlink(missing_ok=True)
    except OSError as exc:
        logger.warning("Strategies liveness snapshot cleanup failed at %s: %s", path, exc)


def _is_finite_number(value: object) -> TypeGuard[int | float]:
    """Return whether a decoded JSON value is a finite non-boolean number."""
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _parse_optional_number(value: object) -> tuple[bool, float | None]:
    """Validate an optional finite float field from decoded JSON."""
    if value is None:
        return True, None
    if _is_finite_number(value):
        return True, float(value)
    return False, None


def _parse_liveness_payload(raw_text: str) -> _ParsedLiveness | None:
    """Decode and validate the required fields of a liveness snapshot file."""
    try:
        data: object = json.loads(raw_text)
    except json.JSONDecodeError:
        return None
    if not isinstance(data, dict):
        return None
    updated_at = data.get("updated_at")
    summary_ok = data.get("summary_ok")
    publisher_attached = data.get("publisher_attached")
    if (
        not _is_finite_number(updated_at)
        or not isinstance(summary_ok, bool)
        or not isinstance(publisher_attached, bool)
    ):
        return None
    last_ok_valid, last_summary_ok_at = _parse_optional_number(data.get("last_summary_ok_at"))
    silence_valid, max_silence = _parse_optional_number(
        data.get("max_live_strategy_silence_seconds")
    )
    if not last_ok_valid or not silence_valid:
        return None
    return _ParsedLiveness(
        updated_at=float(updated_at),
        last_summary_ok_at=last_summary_ok_at,
        summary_ok=summary_ok,
        publisher_attached=publisher_attached,
        max_live_strategy_silence_seconds=max_silence,
    )


def evaluate_liveness_file(
    path: Path,
    *,
    max_age_seconds: float,
    stall_timeout_seconds: float = 0.0,
    now: float | None = None,
) -> tuple[bool, str]:
    """Evaluate whether a strategies-engine liveness snapshot is healthy.

    Separates engine-local failure modes from transient external PostgreSQL
    outages:

    - Fails unhealthy if the snapshot is missing, malformed, or older than
      ``max_age_seconds`` (event loop frozen).
    - Fails unhealthy if no summary bus publisher is attached or if summary
      broadcast has never succeeded since startup.
    - Fails unhealthy if ``stall_timeout_seconds > 0`` and any running
      live-market strategy has been silent longer than ``stall_timeout_seconds``.
    - Remains healthy across a transient PostgreSQL outage after healthy
      startup while the engine event loop continues ticking and live strategies
      continue receiving frames.

    Args:
        path: Path to the JSON liveness snapshot file.
        max_age_seconds: Maximum allowed age for the engine tick.
        stall_timeout_seconds: Maximum allowed live-market strategy silence
            (``0.0`` disables the strategy-silence check).
        now: Optional current epoch timestamp override for deterministic tests.

    Returns:
        Tuple of ``(healthy, reason)``.
    """
    current_time = time.time() if now is None else now
    try:
        raw_text = path.read_text(encoding="utf-8")
    except OSError as exc:
        return False, f"liveness file unreadable: {exc}"
    parsed = _parse_liveness_payload(raw_text)
    if parsed is None:
        return False, "liveness file payload is malformed"
    if current_time - parsed.updated_at > max_age_seconds:
        return (
            False,
            f"liveness snapshot stale ({current_time - parsed.updated_at:.1f}s > {max_age_seconds:.1f}s)",
        )
    if not parsed.publisher_attached:
        return False, "summary publisher unavailable"
    if not parsed.summary_ok and parsed.last_summary_ok_at is None:
        return False, "summary broadcast has never succeeded"
    if (
        stall_timeout_seconds > 0.0
        and parsed.max_live_strategy_silence_seconds is not None
        and parsed.max_live_strategy_silence_seconds > stall_timeout_seconds
    ):
        return (
            False,
            f"live market strategy silent ({parsed.max_live_strategy_silence_seconds:.1f}s > {stall_timeout_seconds:.1f}s)",
        )
    return True, "ok"


def run_healthcheck(*, now: float | None = None) -> int:
    """Run the container healthcheck against the configured liveness file.

    Prints the failure reason to ``stderr`` when unhealthy so ``docker inspect``
    surfaces diagnostic context.

    Args:
        now: Optional epoch timestamp override for deterministic tests.

    Returns:
        ``0`` when healthy, ``1`` when unhealthy.
    """
    healthy, reason = evaluate_liveness_file(
        liveness_file_from_env(),
        max_age_seconds=liveness_max_age_from_env(),
        stall_timeout_seconds=stall_timeout_from_env(),
        now=now,
    )
    if not healthy:
        print(reason, file=sys.stderr)
        return 1
    return 0
