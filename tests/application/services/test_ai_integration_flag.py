"""Unit tests for the strict ``ai_integration_enabled`` truthiness predicate.

Pins the exact value-space contract of
:func:`snapper.application.services.ai_integration_flag.ai_integration_flag_enabled`:
only the parsed boolean ``True`` opens the AI-integration gate. All
three readers obtain the value through
``SettingsService.get_setting_fresh``, which parses every stored
representation through ``_parse_value`` before the predicate sees it —
a stored raw ``true`` arrives as boolean ``True``, a JSON-quoted stored
``'"true"'`` arrives as the string ``'true'`` and stays CLOSED, and the
absent-row case arrives as ``None``. Every non-boolean representation
fails closed at the predicate level.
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

    def test_only_the_parsed_boolean_true_opens_the_gate(self) -> None:
        """Boolean ``True`` — and nothing else — opens the gate.

        The fresh read path (``get_setting_fresh`` → ``_parse_value``)
        turns every legitimate stored enable (the raw string ``true``)
        into a real boolean before the predicate runs, so boolean-only
        acceptance loses no valid enable representation.
        """
        assert ai_integration_flag_enabled(True) is True

    @pytest.mark.parametrize(
        "value",
        [
            False,
            "true",
            "TRUE",
            "True",
            " true ",
            '"true"',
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
        """Every non-boolean-True representation counts as OFF.

        Includes the strings ``'true'`` / ``'TRUE'`` / ``' true '`` —
        what a JSON-quoted or whitespace-mangled stored value parses to
        — which the previous string-accepting predicate would have
        opened on. With parsed fresh reads a string can only mean the
        stored value was NOT a well-formed enable, so the gate must
        fail closed on it, along with ``False``, ``None`` (absent
        row), ints, floats, bytes, containers, and junk.
        """
        assert ai_integration_flag_enabled(value) is False
