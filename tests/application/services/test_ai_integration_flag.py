"""Unit tests for the strict ``ai_integration_enabled`` truthiness predicate.

Pins the exact value-space contract of
:func:`snapper.application.services.ai_integration_flag.ai_integration_flag_enabled`:
only the parsed boolean ``True`` and the verbatim REST string form of
an enable (case-insensitive ``'true'``, surrounding whitespace
tolerated) open the AI-integration gate. Every other representation —
including the truthy raw strings ``'false'`` / ``'0'`` a REST write
leaves in the settings cache — fails closed.
"""

import pytest

from snapper.application.services.ai_integration_flag import AI_INTEGRATION_FLAG_KEY
from snapper.application.services.ai_integration_flag import ai_integration_flag_enabled


class TestAiIntegrationFlagEnabled:
    """Value-space pins for the fail-closed gate predicate."""

    def test_flag_key_constant_names_the_settings_row(self) -> None:
        """The shared constant matches the documented settings key.

        All three readers (MCP middleware, delegate-route dependency,
        public feature-flag endpoint) import this constant, so the pin
        guards against a silent key rename desynchronising the gate
        from the documented operator flow.
        """
        assert AI_INTEGRATION_FLAG_KEY == "ai_integration_enabled"

    @pytest.mark.parametrize("value", [True, "true", "TRUE", "True", " true "])
    def test_explicit_enable_representations_open_the_gate(self, value: object) -> None:
        """Boolean ``True`` and the string ``'true'`` open the gate.

        The boolean arrives via the startup parse path (or a caller
        passing a real bool); the string is the verbatim REST body an
        enable writes into the cache. Case-insensitivity and
        whitespace-stripping mirror what ``_parse_value`` would accept
        on the next restart, keeping pre- and post-restart behaviour
        identical.
        """
        assert ai_integration_flag_enabled(value) is True

    @pytest.mark.parametrize(
        "value",
        [
            False,
            "false",
            "False",
            "FALSE",
            " false ",
            "0",
            "1",
            0,
            1,
            "yes",
            "on",
            "off",
            "enabled",
            "junk",
            "",
            " ",
            None,
            [],
            ["true"],
            {},
            2.5,
            b"true",
        ],
    )
    def test_everything_else_fails_closed(self, value: object) -> None:
        """Every non-enable representation counts as OFF.

        Includes the security-critical truthy strings (``'false'``,
        ``'False'``, ``'0'``, junk) that ``bool()`` would have treated
        as enabled, plus ints, floats, bytes, containers, and ``None``
        — the gate must fail closed on all of them.
        """
        assert ai_integration_flag_enabled(value) is False
