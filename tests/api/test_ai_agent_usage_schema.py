"""Contract coverage for agent subscription reports."""

import json

import pytest
from pydantic import ValidationError

from snapper.api.schemas.ai_agent_usage import AiAgentUsageReport
from snapper.core.json_types import JsonObject

_REPORT: JsonObject = {
    "report_public_id": "018ef404-1234-7000-8000-000000000001",
    "observed_at": "2026-12-29T00:00:00Z",
    "provider": "codex",
    "limit_id": "codex",
}


def test_agent_usage_report_accepts_an_unknown_pool_without_windows() -> None:
    """An authenticated report can carry model data before limits are available.

    Given: A report without pool identity or rate-limit windows.
    When: It is parsed by the request contract.
    Then: Pool identity remains unknown and the window list is empty.
    """
    report = AiAgentUsageReport.model_validate_json(
        json.dumps({**_REPORT, "model": "gpt-6-luna", "effort": "low"})
    )
    assert report.pool_id is None
    assert report.windows == []
    assert report.model == "gpt-6-luna"


@pytest.mark.parametrize(
    "extra",
    [
        {"accountId": "018ef404-1234-7000-8000-000000000001"},
        {"agent_public_id": "018ef404-1234-7000-8000-000000000001"},
        {"pool_id": "018ef404-1234-7000-8000-000000000001"},
        {"observed_at": "2026-12-29T00:00:00"},
    ],
)
def test_agent_usage_report_rejects_untrusted_identity(extra: JsonObject) -> None:
    """Only derived pool and timezone-aware observation identifiers are accepted.

    Given: A report containing forbidden identity data or an ambiguous timestamp.
    When: It is parsed by the request contract.
    Then: Validation fails before telemetry can be persisted.

    Args:
        extra: Fields replacing or supplementing the valid report.
    """
    with pytest.raises(ValidationError):
        AiAgentUsageReport.model_validate_json(json.dumps({**_REPORT, **extra}))


def test_agent_usage_report_accepts_distinct_windows_and_rejects_duplicates() -> None:
    """Rate-limit windows identify durations independently within a report.

    Given: A valid five-hour window and a weekly window.
    When: Distinct and duplicate durations are submitted.
    Then: Distinct observations parse and a repeated duration fails.
    """
    short = {
        "duration_minutes": 300,
        "used_percent": 60,
        "resets_at": "2026-12-29T05:00:00Z",
    }
    long = {
        "duration_minutes": 10080,
        "used_percent": 20,
        "resets_at": "2026-12-31T05:00:00Z",
    }
    report = AiAgentUsageReport.model_validate_json(
        json.dumps({**_REPORT, "pool_id": "d02c0c81af3e51a6", "windows": [short, long]})
    )
    assert [window.duration_minutes for window in report.windows] == [300, 10080]
    with pytest.raises(ValidationError, match="window durations must be distinct"):
        AiAgentUsageReport.model_validate_json(json.dumps({**_REPORT, "windows": [short, short]}))
