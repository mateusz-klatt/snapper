"""Unit tests for the canonical ``ai_integration_enabled`` raw contract.

Pins the exact value-space contract of
:func:`snapper.application.services.ai_integration_flag.ai_integration_flag_enabled`
— only the byte-exact raw string ``'true'`` opens the AI-integration
gate — and the fail-closed behaviour of the shared reader
:func:`~snapper.application.services.ai_integration_flag.read_ai_integration_flag`
that all three surfaces call.

The near-miss cases matter most: ``' true '`` and ``'TRUE'`` are what
``SettingsService._parse_value`` turns into the boolean ``True``
(``json.loads`` tolerates surrounding whitespace; the fallback branch
lower-cases), which is precisely how the previous parsed-value predicate
opened the gate on values that were never a canonical enable. Comparing
the raw stored bytes removes that whole class.

The end-to-end pin that the canonical constant matches what the Settings
API actually writes, and the three-surface battery over a real database,
live in ``tests/application/services/test_ai_integration_flag_surfaces.py``.
"""

import asyncio
from typing import Any
from unittest.mock import AsyncMock

import pytest

from snapper.application.services.ai_integration_flag import AI_INTEGRATION_FLAG_ENABLED_RAW
from snapper.application.services.ai_integration_flag import AI_INTEGRATION_FLAG_KEY
from snapper.application.services.ai_integration_flag import AI_INTEGRATION_FLAG_READ_TIMEOUT_S
from snapper.application.services.ai_integration_flag import AiIntegrationFlagUnavailableError
from snapper.application.services.ai_integration_flag import ai_integration_flag_enabled
from snapper.application.services.ai_integration_flag import read_ai_integration_flag


class TestAiIntegrationFlagEnabled:
    """Value-space pins for the fail-closed gate predicate."""

    def test_flag_key_constant_names_the_settings_row(self) -> None:
        """The shared constant matches the documented settings key.

        All three readers (MCP middleware, delegate-route dependency,
        public feature-flag endpoint) reach this constant through the
        one shared reader, so the pin guards against a silent key rename
        desynchronising the gate from the documented operator flow.
        """
        assert AI_INTEGRATION_FLAG_KEY == "ai_integration_enabled"

    def test_canonical_enable_constant_is_the_bare_lowercase_true(self) -> None:
        """The canonical enable is the exact string ``'true'``.

        Pinned separately from the predicate so a change to the accepted
        representation is a visible, deliberate edit rather than a
        side-effect. The end-to-end test proves this is what the write
        path stores.
        """
        assert AI_INTEGRATION_FLAG_ENABLED_RAW == "true"

    def test_read_timeout_is_bounded_and_positive(self) -> None:
        """The per-request read deadline exists and is short.

        A wedged settings read must not pin a request worker for the
        client's whole timeout budget; the gate is a per-request
        interlock, so the deadline has to be well under any sane
        upstream timeout.
        """
        assert 0 < AI_INTEGRATION_FLAG_READ_TIMEOUT_S <= 5.0

    def test_only_the_canonical_raw_string_opens_the_gate(self) -> None:
        """The exact raw ``'true'`` — and nothing else — opens the gate."""
        assert ai_integration_flag_enabled("true") is True

    @pytest.mark.parametrize(
        "value",
        [
            " true ",
            "true ",
            " true",
            "\ttrue",
            "true\n",
            "TRUE",
            "True",
            "tRuE",
            '"true"',
            "false",
            "False",
            "FALSE",
            " false ",
            "0",
            "1",
            "yes",
            "on",
            "off",
            "enabled",
            "junk",
            "",
            " ",
            "null",
            "[true]",
            "{}",
            None,
        ],
    )
    def test_everything_else_fails_closed(self, value: str | None) -> None:
        """Every non-canonical raw representation counts as OFF.

        ``' true '`` and ``'TRUE'`` are the reproduced regressions: both
        parse to the boolean ``True`` through ``_parse_value``, so the
        previous parsed predicate opened the gate on them across all
        three surfaces. Byte comparison closes it. ``None`` covers the
        absent row, the encrypted row, and the unwired settings service.
        """
        assert ai_integration_flag_enabled(value) is False


class TestReadAiIntegrationFlag:
    """Fail-closed contract of the shared per-request reader."""

    @pytest.mark.asyncio
    async def test_missing_settings_service_reports_closed_without_raising(self) -> None:
        """An unwired service is a definite OFF, not an unavailability.

        During boot the FastAPI lifespan has not yet populated
        ``app.state.settings_service``. The gate must be closed, but the
        public feature-flag projection still has to answer, so this case
        returns False rather than raising.
        """
        assert await read_ai_integration_flag(None) is False

    @pytest.mark.asyncio
    async def test_canonical_raw_value_opens_the_gate(self) -> None:
        """The raw read is the one consulted — never the parsed read."""
        service = AsyncMock()
        service.get_setting_raw_fresh = AsyncMock(return_value="true")
        assert await read_ai_integration_flag(service) is True
        service.get_setting_raw_fresh.assert_awaited_once_with(AI_INTEGRATION_FLAG_KEY)

    @pytest.mark.asyncio
    async def test_database_failure_raises_unavailable_rather_than_returning_false(self) -> None:
        """A raising settings read is an unavailability, never a verdict.

        Reporting False would let a caller conclude the operator had
        disabled the feature; the surfaces must instead emit the
        fail-closed 503. This is the live P0 shape: a PostgreSQL restart
        under traffic.
        """
        service = AsyncMock()
        service.get_setting_raw_fresh = AsyncMock(side_effect=OSError("connection refused"))
        with pytest.raises(AiIntegrationFlagUnavailableError, match="connection refused"):
            await read_ai_integration_flag(service)

    @pytest.mark.asyncio
    async def test_hanging_read_raises_unavailable_after_the_timeout(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A wedged read is bounded and fails closed.

        The timeout is monkeypatched down so the test costs
        milliseconds; the production constant is pinned separately.
        """
        monkeypatch.setattr(
            "snapper.application.services.ai_integration_flag."
            "AI_INTEGRATION_FLAG_READ_TIMEOUT_S",
            0.01,
        )

        async def _hang(_key: str) -> str:
            await asyncio.sleep(10)
            return "true"

        service = AsyncMock()
        service.get_setting_raw_fresh = _hang
        with pytest.raises(AiIntegrationFlagUnavailableError):
            await read_ai_integration_flag(service)

    @pytest.mark.asyncio
    async def test_cancellation_is_not_swallowed_as_unavailability(self) -> None:
        """``CancelledError`` propagates; it is not a flag verdict.

        Client disconnects cancel the request task. Converting that into
        a 503 would mask shutdown and disconnect handling, so the broad
        ``except Exception`` must not catch it.
        """

        async def _cancel(_key: str) -> str:
            raise asyncio.CancelledError

        service = AsyncMock()
        service.get_setting_raw_fresh = _cancel
        with pytest.raises(asyncio.CancelledError):
            await read_ai_integration_flag(service)

    @pytest.mark.parametrize("raw", [" true ", "TRUE", "1", "", None])
    @pytest.mark.asyncio
    async def test_non_canonical_raw_values_report_closed(self, raw: Any) -> None:
        """The reader applies the byte-exact predicate, not a parse."""
        service = AsyncMock()
        service.get_setting_raw_fresh = AsyncMock(return_value=raw)
        assert await read_ai_integration_flag(service) is False
