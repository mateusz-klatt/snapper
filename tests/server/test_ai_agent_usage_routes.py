"""HTTP contract tests for reporting and reading AI agent subscription usage."""

import logging
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from typing import cast
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from loguru import logger

from snapper.auth.dependencies import require_authentication
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.auth.tokens import PERMISSION_SCOPE_VERSION
from snapper.core.json_types import JsonObject
from snapper.data.repository import Repository
from snapper.data.repository_types import AiAgentUsageReportRow
from snapper.server.ai_agent_usage_routes import router
from snapper.server.app import create_app
from snapper.server.dependencies import get_repository_dependency

_PATH = "/api/ai-reviews/agent-usage"
_REPORT_ID = "019d0000-0000-7000-8000-000000000001"
_ANSWER_ID = "019d0000-0000-7000-8000-000000000002"
_USER_ID = "019d0000-0000-7000-8000-000000000003"
_DELEGATE_ID = "019d0000-0000-7000-8000-000000000004"
_BEARER = {"Authorization": "Bearer mock-agent-token"}


def _client(repo: AsyncMock, principal: AuthPrincipal) -> TestClient:
    """Mount the real router with isolated repository and verified auth overrides."""
    app = FastAPI()
    app.include_router(router, prefix="/api")
    app.dependency_overrides[require_authentication] = lambda: principal
    app.dependency_overrides[get_repository_dependency] = lambda: cast(Repository, repo)
    return TestClient(app)


def _principal(
    role: UserRole,
    *,
    permissions: list[str] | None = None,
    active: bool = True,
    user_public_id: str = _USER_ID,
    delegate_public_id: str | None = None,
) -> AuthPrincipal:
    """Return a stable principal with the specified effective token grants."""
    return AuthPrincipal(
        username="agent",
        role=role,
        user_public_id=user_public_id,
        is_active=active,
        permissions=permissions,
        permission_scope_version=PERMISSION_SCOPE_VERSION,
        delegate_public_id=delegate_public_id,
    )


def _report(answer_public_id: str | None = None) -> JsonObject:
    """Return one report in JSON wire shape with an optional answer identifier."""
    return {
        "report_public_id": _REPORT_ID,
        "observed_at": datetime.now(UTC).isoformat(),
        "provider": "codex",
        "limit_id": "codex",
        "pool_id": "aabbccddeeff0011",
        "model": "gpt-6-luna",
        "effort": "low",
        "waiting_signals": 0,
        "answer_public_id": answer_public_id,
    }


def _stored_answer() -> AiAgentUsageReportRow:
    """Return a report row with authenticated answer linkage."""
    answered_at = datetime.now(UTC) - timedelta(minutes=10)
    return {
        "agent_public_id": _USER_ID,
        "report_public_id": _REPORT_ID,
        "role": "review",
        "observed_at": datetime.now(UTC),
        "answer_public_id": _ANSWER_ID,
        "report": {**_report(_ANSWER_ID), "answered_at": answered_at.isoformat()},
    }


def test_agent_usage_routes_are_mounted() -> None:
    """Expose usage routes on the actual app.

    Given: The main FastAPI application.
    When: Its OpenAPI document is generated.
    Then: The overview, ingestion and answer paths are visible.
    """
    paths = create_app().openapi()["paths"]
    assert set(paths[_PATH]) >= {"get", "post"}
    assert "get" in paths[f"{_PATH}/answers/{{role}}/{{answer_public_id}}"]


def test_agent_usage_rejects_anonymous_requests() -> None:
    """Check authentication on all production routes.

    Given: The main FastAPI application and an anonymous caller.
    When: The caller requests telemetry or submits a report.
    Then: The routes reject the calls before accessing telemetry.
    """
    app = create_app()
    repo = AsyncMock(spec=Repository)
    app.dependency_overrides[get_repository_dependency] = lambda: cast(Repository, repo)
    client = TestClient(app)
    responses = (
        client.get(_PATH),
        client.get(f"{_PATH}/answers/review/{_ANSWER_ID}"),
        client.post(_PATH, json=_report()),
    )
    for response in responses:
        assert response.status_code == 401
        assert response.headers["cache-control"] == "no-store"
        assert response.json() == {"detail": "Authentication required"}
    assert repo.mock_calls == []


def test_agent_usage_storage_failure_is_private(caplog: pytest.LogCaptureFixture) -> None:
    """Contain a storage exception that echoes a submitted subscription field.

    Given: A verified reporting agent and a storage exception with private data.
    When: The agent submits a valid report through the main application.
    Then: The response and server logs omit the data echoed by the exception.
    """
    sentinel = "private-subscription-fixture"
    repo = AsyncMock(spec=Repository)
    repo.insert_ai_agent_usage_report.side_effect = RuntimeError(sentinel)
    app = create_app()
    app.dependency_overrides[require_authentication] = lambda: _principal(UserRole.AI_REVIEWER)
    app.dependency_overrides[get_repository_dependency] = lambda: cast(Repository, repo)
    caplog.set_level(logging.DEBUG)
    messages: list[str] = []
    sink_id = logger.add(lambda message: messages.append(str(message)), level="DEBUG")
    try:
        response = TestClient(app).post(
            _PATH, json={**_report(), "model": sentinel}, headers=_BEARER
        )
    finally:
        logger.remove(sink_id)

    assert response.status_code == 500
    assert response.headers["cache-control"] == "no-store"
    repo.insert_ai_agent_usage_report.assert_awaited_once()
    assert sentinel not in response.text
    assert sentinel not in caplog.text
    assert all(sentinel not in message for message in messages)
    assert any("Unhandled RuntimeError on AI agent telemetry request" in msg for msg in messages)


@pytest.mark.parametrize(
    ("role", "expected_role", "recorded"),
    [
        (UserRole.AI_REVIEWER, "review", True),
        (UserRole.AI_DELEGATE, "review", False),
        (UserRole.AI_RESEARCHER, "research", True),
    ],
)
def test_agent_usage_reports_use_authenticated_identity(
    role: UserRole, expected_role: str, recorded: bool
) -> None:
    """Persist identity from the agent's verified token.

    Given: A verified review, legacy delegate or research bearer.
    When: It submits a periodic report.
    Then: The stored row has server-owned identity and retries receive the repository's result.
    """
    repo = AsyncMock(spec=Repository)
    repo.insert_ai_agent_usage_report.return_value = recorded
    client = _client(repo, _principal(role))
    response = client.post(_PATH, json=_report(), headers=_BEARER)
    assert response.status_code == 200
    assert response.json() == {"report_public_id": _REPORT_ID, "recorded": recorded}
    row = repo.insert_ai_agent_usage_report.await_args.args[0]
    assert row["agent_public_id"] == _USER_ID
    assert row["role"] == expected_role
    assert row["report_public_id"] == _REPORT_ID
    assert row["report"]["pool_id"] == "aabbccddeeff0011"
    assert row["report"]["answered_at"] is None
    assert row["answer_public_id"] is None
    repo.get_ai_review.assert_not_awaited()


@pytest.mark.parametrize("authorization", ["", "Basic dGVzdA==", "Bearer    "])
def test_agent_usage_rejects_cookie_only_identity(authorization: str) -> None:
    """Refuse telemetry submissions authenticated by a cookie alone.

    Given: A verified review principal and no valid bearer presentation.
    When: The principal tries to submit a usage report.
    Then: The server asks for bearer authentication without writing usage.
    """
    repo = AsyncMock(spec=Repository)
    client = _client(repo, _principal(UserRole.AI_REVIEWER))
    response = client.post(_PATH, json=_report(), headers={"Authorization": authorization})
    assert response.status_code == 401
    assert response.headers["WWW-Authenticate"] == "Bearer"
    repo.insert_ai_agent_usage_report.assert_not_awaited()


@pytest.mark.parametrize(
    "principal",
    [
        _principal(UserRole.ADMIN),
        _principal(UserRole.AI_REVIEWER, permissions=[]),
        _principal(UserRole.AI_RESEARCHER, permissions=[]),
        _principal(UserRole.AI_RESEARCHER, active=False),
        _principal(UserRole.AI_REVIEWER, user_public_id=""),
    ],
)
def test_agent_usage_refuses_non_reporting_tokens(principal: AuthPrincipal) -> None:
    """Enforce active agent identity and effective reporting scope.

    Given: An inactive, non-agent, identity-less or scope-limited principal.
    When: A report is posted with a bearer header.
    Then: The control fails before the report reaches persistence.
    """
    repo = AsyncMock(spec=Repository)
    response = _client(repo, principal).post(_PATH, json=_report(), headers=_BEARER)
    assert response.status_code == 403
    repo.insert_ai_agent_usage_report.assert_not_awaited()


def test_agent_usage_refuses_client_supplied_identity() -> None:
    """Keep reporting identity out of the report contract.

    Given: An authenticated review bearer.
    When: A report body contains a role and reporter identity.
    Then: Strict validation rejects the fields without inserting a report.
    """
    repo = AsyncMock(spec=Repository)
    client = _client(repo, _principal(UserRole.AI_REVIEWER))
    payload = {**_report(), "role": "research", "agent_public_id": _DELEGATE_ID}
    response = client.post(_PATH, json=payload, headers=_BEARER)
    assert response.status_code == 422
    repo.insert_ai_agent_usage_report.assert_not_awaited()


def test_agent_usage_accepts_a_review_from_its_responder() -> None:
    """Allow answer metadata from the actual review responder.

    Given: A terminal accepted decision by the authenticated reviewer.
    When: That reviewer posts usage for the answer.
    Then: The usage report stores the verified answer link.
    """
    repo = AsyncMock(spec=Repository)
    answered_at = datetime.now(UTC) - timedelta(minutes=10)
    repo.get_ai_review.return_value = {
        "status": "resolved_rejected",
        "responding_delegate_public_id": _DELEGATE_ID,
        "resolved_at": answered_at,
    }
    repo.insert_ai_agent_usage_report.return_value = True
    principal = _principal(UserRole.AI_REVIEWER, delegate_public_id=_DELEGATE_ID)
    response = _client(repo, principal).post(_PATH, json=_report(_ANSWER_ID), headers=_BEARER)
    assert response.status_code == 200
    repo.get_ai_review.assert_awaited_once_with(_ANSWER_ID)
    row = repo.insert_ai_agent_usage_report.await_args.args[0]
    assert row["answer_public_id"] == _ANSWER_ID
    assert row["report"]["answered_at"] == answered_at.isoformat()
    assert row["observed_at"] > answered_at


def test_agent_usage_rejects_a_reading_older_than_the_answer() -> None:
    """Keep earlier quota observations separate from accepted answers.

    Given: A terminal decision by the reporting reviewer.
    When: The reviewer attaches a usage reading captured before the decision.
    Then: The older reading is rejected without creating an answer link.
    """
    repo = AsyncMock(spec=Repository)
    answered_at = datetime.now(UTC)
    repo.get_ai_review.return_value = {
        "status": "resolved_approved",
        "responding_delegate_public_id": _DELEGATE_ID,
        "resolved_at": answered_at,
    }
    principal = _principal(UserRole.AI_REVIEWER, delegate_public_id=_DELEGATE_ID)
    payload = _report(_ANSWER_ID)
    payload["observed_at"] = (answered_at - timedelta(seconds=1)).isoformat()
    response = _client(repo, principal).post(_PATH, json=payload, headers=_BEARER)
    assert response.status_code == 422
    assert response.json() == {"detail": "An answer-linked report cannot predate the answer"}
    repo.insert_ai_agent_usage_report.assert_not_awaited()


@pytest.mark.parametrize(
    ("review", "delegate_public_id"),
    [
        (None, _DELEGATE_ID),
        ({"status": "pending", "responding_delegate_public_id": _DELEGATE_ID}, _DELEGATE_ID),
        ({"status": "resolved_approved", "responding_delegate_public_id": None}, None),
        ({"status": "resolved_approved", "responding_delegate_public_id": _USER_ID}, _DELEGATE_ID),
        (
            {
                "status": "resolved_approved",
                "responding_delegate_public_id": _DELEGATE_ID,
                "resolved_at": None,
            },
            _DELEGATE_ID,
        ),
    ],
)
def test_agent_usage_rejects_unverified_review_linkage(
    review: JsonObject | None, delegate_public_id: str | None
) -> None:
    """Refuse unverified review linkage without exposing review state.

    Given: A missing, unresolved, unowned or foreign review.
    When: A reporter tries to attach its usage to the review.
    Then: The server responds with the same refusal and writes no usage.
    """
    repo = AsyncMock(spec=Repository)
    repo.get_ai_review.return_value = review
    principal = _principal(UserRole.AI_REVIEWER, delegate_public_id=delegate_public_id)
    response = _client(repo, principal).post(_PATH, json=_report(_ANSWER_ID), headers=_BEARER)
    assert response.status_code == 404
    assert response.json() == {"detail": "Answered review not found"}
    repo.insert_ai_agent_usage_report.assert_not_awaited()


def test_agent_usage_rejects_unverified_research_linkage() -> None:
    """Refuse to attach reports to research answers without author evidence.

    Given: A valid research agent bearer and a client-supplied answer identifier.
    When: The agent posts the report.
    Then: The unsupported link is rejected without a write.
    """
    repo = AsyncMock(spec=Repository)
    principal = _principal(UserRole.AI_RESEARCHER)
    response = _client(repo, principal).post(_PATH, json=_report(_ANSWER_ID), headers=_BEARER)
    assert response.status_code == 422
    repo.get_ai_review.assert_not_awaited()
    repo.insert_ai_agent_usage_report.assert_not_awaited()


@pytest.mark.parametrize(
    "principal",
    [
        _principal(UserRole.VIEWER),
        _principal(UserRole.OPERATOR, permissions=[Permission.READ_AI_INTEGRATION.value]),
        _principal(UserRole.ADMIN, permissions=[Permission.READ_ALL_SCOPES.value]),
    ],
)
def test_agent_usage_reads_require_both_permissions(principal: AuthPrincipal) -> None:
    """Require both global scope and AI integration read permissions.

    Given: A principal missing either permission.
    When: The overview and answer endpoints are read.
    Then: Both reads are rejected before the repository is called.
    """
    repo = AsyncMock(spec=Repository)
    client = _client(repo, principal)
    assert client.get(_PATH).status_code == 403
    assert client.get(f"{_PATH}/answers/review/{_ANSWER_ID}").status_code == 403
    repo.list_ai_agent_usage_reports.assert_not_awaited()
    repo.get_ai_agent_usage_report_for_answer.assert_not_awaited()


def test_agent_usage_overview_reads_bounded_history() -> None:
    """Project a verified report under its known pool.

    Given: A global reader and one stored report.
    When: The overview is requested.
    Then: The repository query is bounded and the known pool contains the agent.
    """
    repo = AsyncMock(spec=Repository)
    repo.list_ai_agent_usage_reports.return_value = [_stored_answer()]
    response = _client(repo, _principal(UserRole.ADMIN)).get(_PATH)
    assert response.status_code == 200
    payload = response.json()
    assert payload["pools"][0]["pool_id"] == "aabbccddeeff0011"
    assert payload["pools"][0]["agents"][0]["agent_public_id"] == _USER_ID
    kwargs = repo.list_ai_agent_usage_reports.await_args.kwargs
    assert kwargs["until"] - kwargs["since"] == timedelta(days=7)
    assert kwargs["until"] <= datetime.now(UTC)
    assert kwargs["limit"] == 10_000


def test_agent_usage_normalizes_reset_times_to_utc() -> None:
    """Use the same UTC wire format for new and existing quota windows.

    Given: A new report and an existing report whose reset times use a non-UTC offset.
    When: The report is written and the overview and answer endpoints read the stored report.
    Then: The stored new window and both response windows encode the same instant in UTC.
    """
    utc_reset = (datetime.now(UTC) + timedelta(hours=2)).replace(microsecond=0)
    offset_reset = utc_reset.astimezone(timezone(timedelta(hours=1)))
    wire_reset = utc_reset.isoformat().replace("+00:00", "Z")
    window: JsonObject = {
        "duration_minutes": 10080,
        "used_percent": 20,
        "resets_at": offset_reset.isoformat(),
    }
    repo = AsyncMock(spec=Repository)
    repo.insert_ai_agent_usage_report.return_value = True
    reporter = _client(repo, _principal(UserRole.AI_REVIEWER))
    posted = reporter.post(_PATH, json={**_report(), "windows": [window]}, headers=_BEARER)
    assert posted.status_code == 200
    written = repo.insert_ai_agent_usage_report.await_args.args[0]
    assert written["report"]["windows"][0]["resets_at"] == wire_reset

    old_row = _stored_answer()
    old_row["report"]["windows"] = [window]
    repo.list_ai_agent_usage_reports.return_value = [old_row]
    repo.get_ai_agent_usage_report_for_answer.return_value = old_row
    reader = _client(repo, _principal(UserRole.ADMIN))
    overview = reader.get(_PATH)
    answer = reader.get(f"{_PATH}/answers/review/{_ANSWER_ID}")
    assert overview.status_code == answer.status_code == 200
    windows = overview.json()["pools"][0]["windows"]
    [weekly] = [item for item in windows if item["duration_minutes"] == 10080]
    assert weekly["resets_at"] == wire_reset
    assert answer.json()["reading"]["windows"][0]["resets_at"] == wire_reset


def test_agent_usage_overview_without_reports_is_explicitly_unknown() -> None:
    """Return no known usage before a reporter has supplied a reading.

    Given: A global reader and an empty subscription history.
    When: The reader requests the overview.
    Then: The overall status is unknown and there are no pools.
    """
    repo = AsyncMock(spec=Repository)
    repo.list_ai_agent_usage_reports.return_value = []
    response = _client(repo, _principal(UserRole.ADMIN)).get(_PATH)
    assert response.status_code == 200
    assert response.json()["status"] == "unknown"
    assert response.json()["pools"] == []


@pytest.mark.parametrize("known", [True, False])
def test_agent_usage_reads_authored_answer_or_explicit_unknown(known: bool) -> None:
    """Return answer metadata with an explicit knowledge status.

    Given: A global reader looking up an answer with or without a report.
    When: The answer usage endpoint is requested.
    Then: A linked report is returned, and a missing report has an explicit unknown status.
    """
    repo = AsyncMock(spec=Repository)
    repo.get_ai_agent_usage_report_for_answer.return_value = _stored_answer() if known else None
    client = _client(repo, _principal(UserRole.ADMIN))
    response = client.get(f"{_PATH}/answers/review/{_ANSWER_ID}")
    assert response.status_code == 200
    repo.get_ai_agent_usage_report_for_answer.assert_awaited_once_with("review", _ANSWER_ID)
    payload = response.json()
    if known:
        assert payload["status"] == "known"
        assert payload["reading"]["role"] == "review"
        assert payload["reading"]["answer_public_id"] == _ANSWER_ID
        assert payload["reading"]["answered_at"] != payload["reading"]["observed_at"]
    else:
        assert payload == {"status": "unknown", "reading": None}
