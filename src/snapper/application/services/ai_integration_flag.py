"""Strict truthiness contract for the ``ai_integration_enabled`` flag.

Single source of truth for the fail-closed AI-integration feature
gate shared by its three readers:

    - :class:`snapper.mcp.server.FeatureFlagMiddleware` (``/api/mcp``),
    - :func:`snapper.server.ai_delegate_routes.require_ai_integration_enabled`
      (``/api/ai-delegates/*`` and ``/api/ai-researchers``),
    - :func:`snapper.config.settings_routes.get_public_feature_flags`
      (``GET /api/settings/features``).

All three readers obtain the value through
``SettingsService.get_setting_fresh``: a per-request indexed SELECT of
the active settings row, decrypted and parsed through
``SettingsService._parse_value``. Fresh reads close two whole failure
classes the previous cached reads had:

    - Multi-worker fail-stale — each Uvicorn worker holds its own
      ``SettingsService`` cache and the API process has no
      ``system.settings`` subscriber, so a mutation handled by one
      worker left every other worker's cached value (e.g. an enabled
      flag) active until restart. A fresh read sees the committed DB
      truth in every worker on the very next request.
    - Representation flip — the REST write path used to cache the raw
      request string while startup and ZMQ subscribers parse it, so the
      same stored value could be OFF immediately after the write and ON
      after a restart. Fresh reads run every stored string through the
      same ``_parse_value``, so the pre- and post-restart views are
      identical by construction.

Because ``_parse_value`` is JSON-first, the value space reaching the
predicate is fully normalised: a stored raw ``true`` (any legitimate
enable) arrives as the boolean ``True``, while a JSON-quoted stored
``'"true"'`` arrives as the *string* ``'true'``, ``'0'``/``'1'`` arrive
as ints, and unparseable junk stays a raw string. The predicate
therefore accepts exactly one representation — the boolean ``True`` —
and everything else is OFF. There is deliberately no string branch: with
parsed fresh reads it would be dead code for a legitimate enable, and a
live string branch would quietly open the gate on a JSON-quoted or
whitespace-mangled stored value that was never an explicit enable.

Cost note: this is one indexed settings SELECT per gated request,
deliberate for a security interlock — an operator disable must be
honoured on the next request, in every worker, with no broadcast or
cache-coherency dependency.
"""

from typing import Final

AI_INTEGRATION_FLAG_KEY: Final[str] = "ai_integration_enabled"
"""Settings key gating ``/api/mcp``, ``/api/ai-delegates/*``, ``/api/ai-researchers``."""


def ai_integration_flag_enabled(value: object) -> bool:
    """Return True only for the parsed boolean ``True``.

    Args:
        value: Whatever ``SettingsService.get_setting_fresh`` returned
            for :data:`AI_INTEGRATION_FLAG_KEY` — the decrypted stored
            value run through ``SettingsService._parse_value``, or
            ``None`` when no active row exists (see the module
            docstring for the normalised value space).

    Returns:
        True when ``value is True`` — the representation every
        legitimate enable produces after the fresh parsed read. Every
        other value — ``False``, ``None`` (absent row), the strings
        ``'true'`` (a JSON-quoted stored ``'"true"'``), ``'false'``,
        ``'0'``, the ints ``0`` / ``1``, and arbitrary junk — is OFF:
        the gate fails closed on anything that is not an explicit,
        well-formed enable.
    """
    return value is True
