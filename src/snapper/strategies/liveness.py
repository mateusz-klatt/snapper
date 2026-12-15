"""Strategies-engine liveness snapshot, container healthcheck, and stall timeout contract.

Kept strictly on Python's standard library so both :mod:`snapper.config.env_contract`
and the container healthcheck command can import this module without pulling the
strategy runtime, SQLAlchemy, or FastAPI into memory.

Environment variables registered in :data:`ENV_VARS`:

- ``STRATEGIES_LIVENESS_FILE`` (default ``/tmp/snapper-strategies-liveness.json``):
  atomic JSON heartbeat file updated on every strategies-engine summary tick.
- ``STRATEGIES_LIVENESS_MAX_AGE_SECONDS`` (default ``60``, floor ``15``):
  maximum age of the liveness snapshot and of the last healthy DB/summary
  broadcast before the container healthcheck returns exit code ``1``.
- ``STRATEGY_STALL_TIMEOUT_SECONDS`` (default ``300``, floor ``60``, ``0`` disables):
  maximum silence on a market-subscribed strategy's ZMQ subscriber loop before
  it reconnects its subscriber socket in place.
"""

import json
import logging
import math
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Final
from typing import TypeGuard

logger = logging.getLogger(__name__)

DEFAULT_LIVENESS_FILE: Final[str] = "/tmp/snapper-strategies-liveness.json"
DEFAULT_LIVENESS_MAX_AGE_SECONDS: Final[float] = 60.0
MIN_LIVENESS_MAX_AGE_SECONDS: Final[float] = 15.0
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
    summary_consecutive_failures: int
    running_strategies: int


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
        return DEFAULT_LIVENESS_MAX_AGE_SECONDS
    if not math.isfinite(parsed) or parsed <= 0.0:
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
        return DEFAULT_STALL_TIMEOUT_SECONDS
    if not math.isfinite(parsed) or parsed < 0.0:
        return DEFAULT_STALL_TIMEOUT_SECONDS
    if parsed == 0.0:
        return 0.0
    return max(parsed, MIN_STALL_TIMEOUT_SECONDS)


def stall_timeout_from_env() -> float:
    """Read the strategy subscriber stall timeout from the process environment.

    Returns:
        Timeout in seconds, or ``0.0`` when disabled.
    """
    return resolve_stall_timeout(os.getenv(STALL_TIMEOUT_ENV_VAR))


def write_liveness_snapshot(path: Path, snapshot: StrategiesLivenessSnapshot) -> bool:
    """Atomically persist one strategies-engine liveness snapshot.

    Writes to a sibling temporary file and replaces the target path so a
    concurrent Docker healthcheck never observes a half-written JSON file.

    Args:
        path: Target liveness JSON file path.
        snapshot: Current liveness state.

    Returns:
        ``True`` on success, ``False`` if the filesystem write failed.
    """
    payload = json.dumps(
        {
            "updated_at": snapshot.updated_at,
            "last_summary_ok_at": snapshot.last_summary_ok_at,
            "summary_ok": snapshot.summary_ok,
            "summary_consecutive_failures": snapshot.summary_consecutive_failures,
            "running_strategies": snapshot.running_strategies,
        },
        sort_keys=True,
    )
    tmp_path = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        tmp_path.write_text(payload, encoding="utf-8")
        os.replace(tmp_path, path)
    except OSError as exc:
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


def _parse_liveness_payload(raw_text: str) -> tuple[float, float | None, bool] | None:
    """Decode and validate the required fields of a liveness snapshot file."""
    try:
        data: object = json.loads(raw_text)
    except json.JSONDecodeError:
        return None
    if not isinstance(data, dict):
        return None
    updated_at = data.get("updated_at")
    last_summary_ok_at = data.get("last_summary_ok_at")
    summary_ok = data.get("summary_ok")
    if not _is_finite_number(updated_at) or not isinstance(summary_ok, bool):
        return None
    if last_summary_ok_at is not None and not _is_finite_number(last_summary_ok_at):
        return None
    return (
        float(updated_at),
        float(last_summary_ok_at) if last_summary_ok_at is not None else None,
        summary_ok,
    )


def evaluate_liveness_file(
    path: Path,
    *,
    max_age_seconds: float,
    now: float | None = None,
) -> tuple[bool, str]:
    """Evaluate whether a strategies-engine liveness snapshot is healthy.

    A brief transient PostgreSQL restart (shorter than ``max_age_seconds``)
    keeps the container healthy while the summary loop continues ticking and
    recovers on its own. A frozen event loop or a persistent DB/summary outage
    exceeding ``max_age_seconds`` fails the check.

    Args:
        path: Path to the JSON liveness snapshot file.
        max_age_seconds: Maximum allowed age for the tick and last healthy summary.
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
    updated_at, last_summary_ok_at, summary_ok = parsed
    if current_time - updated_at > max_age_seconds:
        return (
            False,
            f"liveness snapshot stale ({current_time - updated_at:.1f}s > {max_age_seconds:.1f}s)",
        )
    if not summary_ok and (
        last_summary_ok_at is None or current_time - last_summary_ok_at > max_age_seconds
    ):
        return False, "summary/database broadcast unhealthy beyond max age"
    return True, "ok"


def run_healthcheck(*, now: float | None = None) -> int:
    """Run the container healthcheck against the configured liveness file.

    Args:
        now: Optional epoch timestamp override for deterministic tests.

    Returns:
        ``0`` when healthy, ``1`` when unhealthy.
    """
    healthy, _reason = evaluate_liveness_file(
        liveness_file_from_env(),
        max_age_seconds=liveness_max_age_from_env(),
        now=now,
    )
    return 0 if healthy else 1
