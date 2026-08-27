"""Strict truthiness contract for the ``ai_integration_enabled`` flag.

Single source of truth for the fail-closed AI-integration feature
gate shared by its three readers:

    - :class:`snapper.mcp.server.FeatureFlagMiddleware` (``/api/mcp``),
    - :func:`snapper.server.ai_delegate_routes.require_ai_integration_enabled`
      (``/api/ai-delegates/*`` and ``/api/ai-researchers``),
    - :func:`snapper.config.settings_routes.get_public_feature_flags`
      (``GET /api/settings/features``).

Why a strict predicate instead of ``bool(...)``: the representations
that reach the readers through ``SettingsService.get_setting`` are not
uniform.

    - Startup load — ``SettingsService._load_all_settings`` runs every
      stored string through ``SettingsService._parse_value``, so
      ``'true'`` / ``'false'`` (any case) become real booleans, ``'0'``
      / ``'1'`` become ints, and unparseable junk stays a raw string.
    - Runtime REST write — ``POST /api/settings/{key}/set`` accepts a
      string body (``SettingUpdateBody.value: str``) and
      ``SettingsService.update_setting`` caches the caller's value
      VERBATIM (``self._cache[key] = value``) without re-parsing.
      Until the process restarts, readers in the serving process see
      the raw request string: ``'true'``, ``'false'``, or junk.
    - Cross-process ZMQ refresh — subscribers re-parse the broadcast
      value with ``SettingsService._parse_value``, yielding parsed
      values again.

``bool(...)`` over that contract is a security bug: the raw strings
``'false'``, ``'False'``, ``'0'`` and arbitrary junk are all truthy
and would OPEN the gate. :func:`ai_integration_flag_enabled` accepts
exactly the two representations a legitimate enable produces — the
parsed boolean ``True`` and the verbatim REST string form — and
treats every other value as OFF.
"""

from typing import Final

AI_INTEGRATION_FLAG_KEY: Final[str] = "ai_integration_enabled"
"""Settings key gating ``/api/mcp``, ``/api/ai-delegates/*``, ``/api/ai-researchers``."""


def ai_integration_flag_enabled(value: object) -> bool:
    """Return True only for an explicit, well-formed enable value.

    Args:
        value: Whatever ``SettingsService.get_setting`` returned for
            :data:`AI_INTEGRATION_FLAG_KEY` — a parsed boolean after
            startup load or a cross-process ZMQ refresh, or the
            verbatim REST body string after a same-process
            ``update_setting`` (see the module docstring for the
            traced cache contract).

    Returns:
        True when ``value is True``, or when ``value`` is a string
        whose stripped, lowercased form equals ``"true"`` (the
        verbatim REST representation of an enable, matching what
        ``_parse_value`` would turn into ``True`` on the next
        restart). Every other value — ``False``, ``'false'`` /
        ``'False'``, ``'0'``, ``0`` / ``1``, ``'yes'``, ``None``,
        and arbitrary junk — is OFF: the gate fails closed on
        anything that is not an explicit enable.
    """
    if value is True:
        return True
    return isinstance(value, str) and value.strip().lower() == "true"
