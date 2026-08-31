"""Canonical raw contract for the ``ai_integration_enabled`` flag.

Single source of truth for the fail-closed AI-integration feature
gate shared by its three readers:

    - :class:`snapper.mcp.server.FeatureFlagMiddleware` (``/api/mcp``),
    - :func:`snapper.server.ai_delegate_routes.require_ai_integration_enabled`
      (``/api/ai-delegates/*`` and ``/api/ai-researchers``),
    - :func:`snapper.config.settings_routes.get_public_feature_flags`
      (``GET /api/settings/features``).

All three readers obtain the value through the single helper
:func:`read_ai_integration_flag`, which performs a dedicated
**canonical RAW** read: ``SettingsService.get_setting_raw_fresh`` returns
the exact string stored in the active settings row, with no JSON parsing
and no ``bool``/``int``/``float`` coercion.

Why the raw read, and not ``get_setting_fresh``
    ``SettingsService._parse_value`` is deliberately permissive so
    heterogeneous operator-entered settings stay usable: it runs
    ``json.loads`` first (which tolerates surrounding whitespace, so
    ``' true '`` becomes the boolean ``True``) and then falls back to
    ``value.lower() in ("true", "false")`` (so ``'TRUE'`` also becomes
    ``True``). A predicate of ``value is True`` over that parsed space
    therefore OPENS the gate on stored values that were never a
    canonical enable — reproduced on SQLite for ``' true '`` and
    ``'TRUE'`` on all three surfaces. Parsing is the wrong layer for a
    security interlock: the interlock must compare bytes, not intent.

The canonical enable representation
    :data:`AI_INTEGRATION_FLAG_ENABLED_RAW` is the exact string
    ``'true'``. That is what a canonical enable through the Settings API
    stores, by both routes into ``SettingsService.update_setting``:

    - ``POST /api/settings/ai_integration_enabled/set`` carries
      ``value: str`` (``SettingUpdateBody``), and
      ``_serialize_value('true')`` is ``str('true')`` — ``'true'``;
    - a programmatic ``update_setting(key, True)`` hits the ``bool``
      branch of ``_serialize_value``, which returns the literal
      ``'true'``.

    :func:`ai_integration_flag_enabled` accepts that byte sequence and
    nothing else. ``' true '``, ``'TRUE'``, ``'True'``, ``'1'``,
    ``'yes'``, ``''``, ``'false'``, arbitrary junk, an absent row, and an
    encrypted row are all OFF. The end-to-end pin
    (enable through the real Settings API, then assert the gate is OPEN
    on all three surfaces) lives in the test suite so the constant can
    never drift away from what the write path actually stores.

Fail-closed on an unavailable database
    A settings read that raises (PostgreSQL restart, exhausted pool) or
    that hangs is NOT a 500 and NOT an open gate: it raises
    :class:`AiIntegrationFlagUnavailableError`, which every surface
    translates into the same 503 ``feature_disabled`` envelope. The read
    is bounded by :data:`AI_INTEGRATION_FLAG_READ_TIMEOUT_S` through
    ``asyncio.wait_for`` so a wedged connection cannot pin a request
    worker for the client's whole timeout budget. This is the live P0
    scenario: a database restart must make the AI surface unreachable,
    never accidentally reachable and never a stack trace.

Cost note: this is one indexed settings SELECT per gated request,
deliberate for a security interlock — an operator disable must be
honoured on the next request, in every worker, with no broadcast or
cache-coherency dependency.
"""

import asyncio
from typing import Final

from loguru import logger

from snapper.application.services.settings import SettingsService

AI_INTEGRATION_FLAG_KEY: Final[str] = "ai_integration_enabled"
"""Settings key gating ``/api/mcp``, ``/api/ai-delegates/*``, ``/api/ai-researchers``."""

AI_INTEGRATION_FLAG_ENABLED_RAW: Final[str] = "true"
"""The ONLY stored raw string that opens the gate (see module docstring)."""

AI_INTEGRATION_FLAG_READ_TIMEOUT_S: Final[float] = 2.0
"""Hard deadline for the per-request flag read; expiry fails closed."""


class AiIntegrationDisabledError(Exception):
    """Raised when the AI-integration gate refuses a request.

    Covers both fail-closed causes — the flag is not canonically
    enabled, and the flag could not be read at all — because both must
    reach the client as the identical 503 ``feature_disabled`` envelope.
    Caught by :func:`snapper.server.ai_delegate_routes.ai_integration_disabled_handler`
    (registered on the FastAPI app in :mod:`snapper.server.app`) and
    translated into a 503 :class:`JSONResponse` whose body matches the
    MCP sub-app's :class:`~snapper.mcp.server.FeatureFlagMiddleware`
    envelope EXACTLY (``{"error_code": "feature_disabled", "detail": ...}``).
    """


class AiIntegrationFlagUnavailableError(Exception):
    """Raised by :func:`read_ai_integration_flag` when the DB read fails.

    Distinct from :class:`AiIntegrationDisabledError` so each surface
    can log the operational cause (database down, read timed out) while
    still emitting the same fail-closed 503 to the client. Never leaks
    to the wire: all three readers catch it.
    """


def ai_integration_flag_enabled(value: str | None) -> bool:
    """Return True only for the exact canonical raw enable.

    Args:
        value: The raw stored string from
            ``SettingsService.get_setting_raw_fresh`` for
            :data:`AI_INTEGRATION_FLAG_KEY`, or ``None`` when no active
            row exists, when the active row is encrypted, or when no
            settings service is wired yet.

    Returns:
        True when ``value`` is byte-for-byte
        :data:`AI_INTEGRATION_FLAG_ENABLED_RAW`. Everything else is OFF,
        including the near-misses ``' true '``, ``'TRUE'``, ``'True'``,
        ``'"true"'``, ``'1'``, ``'yes'``, ``''``, ``'false'``, junk and
        ``None`` — no trimming, no case folding, no parsing.
    """
    return value == AI_INTEGRATION_FLAG_ENABLED_RAW


async def read_ai_integration_flag(settings_service: SettingsService | None) -> bool:
    """Read the gate state with a bounded, canonical, fail-closed read.

    The one helper all three gate surfaces use, so the read shape, the
    timeout and the failure classification cannot drift apart between
    ``/api/mcp``, ``/api/ai-delegates/*`` and
    ``GET /api/settings/features``.

    Args:
        settings_service: The initialised singleton, or ``None`` when
            the FastAPI lifespan has not wired it yet. ``None`` is a
            definite OFF (not an unavailability): the surface stays
            closed until both the service exists AND an operator has
            enabled the flag, and reporting it as OFF keeps the public
            feature-flag projection answerable during boot.

    Returns:
        True only when the active settings row holds the canonical raw
        enable; False for every other stored representation, an absent
        row, an encrypted row, and an unwired service.

    Raises:
        AiIntegrationFlagUnavailableError: The settings read raised or
            exceeded :data:`AI_INTEGRATION_FLAG_READ_TIMEOUT_S`. Callers
            MUST translate this into the same fail-closed 503 as a
            disabled flag — never a 500, and never an open gate.
    """
    if settings_service is None:
        return False
    try:
        raw = await asyncio.wait_for(
            settings_service.get_setting_raw_fresh(AI_INTEGRATION_FLAG_KEY),
            timeout=AI_INTEGRATION_FLAG_READ_TIMEOUT_S,
        )
    except Exception as exc:
        logger.error(
            f"AI-integration flag read failed ({type(exc).__name__}: {exc}); "
            "failing closed with 503"
        )
        raise AiIntegrationFlagUnavailableError(
            f"Could not read the '{AI_INTEGRATION_FLAG_KEY}' setting: {exc}"
        ) from exc
    return ai_integration_flag_enabled(raw)
