"""Authenticated agent-usage ingestion and global read-only projections."""

import json
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Annotated
from typing import cast
from uuid import UUID

from fastapi import APIRouter
from fastapi import Depends
from fastapi import HTTPException
from fastapi import status
from fastapi.security import HTTPAuthorizationCredentials
from fastapi.security import HTTPBearer

from snapper.api.schemas.ai_agent_usage import AiAgentUsageAnswerResponse
from snapper.api.schemas.ai_agent_usage import AiAgentUsageOverview
from snapper.api.schemas.ai_agent_usage import AiAgentUsageReading
from snapper.api.schemas.ai_agent_usage import AiAgentUsageReport
from snapper.api.schemas.ai_agent_usage import AiAgentUsageReportReceipt
from snapper.api.schemas.ai_agent_usage import AiAgentUsageRole
from snapper.application.ai_agent_usage import project_ai_agent_usage
from snapper.auth.dependencies import require_authentication
from snapper.auth.dependencies import require_permission
from snapper.auth.dependencies import validate_csrf_token
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.permissions import has_effective_permission
from snapper.auth.domain.permissions import has_global_read_permission
from snapper.auth.domain.permissions import is_ai_review_decision_capable
from snapper.auth.domain.roles import AI_AGENT_USAGE_REPORT_ROLES
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.core.json_types import JsonObject
from snapper.core.types import AiReviewStatusEnum
from snapper.data.repository import Repository
from snapper.data.repository_types import AiAgentUsageReportRow
from snapper.server.dependencies import get_repository_dependency
from snapper.server.json_body import json_body
from snapper.server.json_body import openapi_schema

router = APIRouter(prefix="/ai-reviews/agent-usage", tags=["ai-reviews"])

_REPORT_BEARER = HTTPBearer(auto_error=False)
_HISTORY_WINDOW = timedelta(days=7)
_HISTORY_LIMIT = 10_000
_ANSWERED_REVIEW_STATUSES = frozenset(
    {AiReviewStatusEnum.RESOLVED_APPROVED.value, AiReviewStatusEnum.RESOLVED_REJECTED.value}
)


def _require_usage_reporter(
    principal: Annotated[AuthPrincipal, Depends(require_authentication)],
    bearer: Annotated[HTTPAuthorizationCredentials | None, Depends(_REPORT_BEARER)],
) -> tuple[AuthPrincipal, AiAgentUsageRole]:
    """Derive a reporter's role from the effective grant on its bearer.

    Args:
        principal: Verified identity returned by the shared authentication dependency.
        bearer: Explicit bearer header presentation, excluding cookie-only sessions.

    Returns:
        Verified principal and server-assigned reporting role.

    Raises:
        HTTPException: If bearer presentation or an active agent capability is missing.
    """
    if bearer is None or not bearer.credentials.strip():
        raise HTTPException(
            status.HTTP_401_UNAUTHORIZED,
            detail="Agent usage reports require bearer authentication",
            headers={"WWW-Authenticate": "Bearer"},
        )
    if principal.is_active and principal.user_public_id:
        reporter_role = AI_AGENT_USAGE_REPORT_ROLES.get(principal.role)
        if reporter_role == "review" and is_ai_review_decision_capable(
            principal.role, principal.permissions, principal.permission_scope_version
        ):
            return principal, reporter_role
        if reporter_role == "research" and has_effective_permission(
            principal.role,
            principal.permissions,
            principal.permission_scope_version,
            Permission.SUBMIT_MARKET_VIEW,
        ):
            return principal, reporter_role
    raise HTTPException(
        status.HTTP_403_FORBIDDEN,
        detail="Agent usage reports require an active review or research agent",
    )


def _require_global_usage_read(
    principal: Annotated[
        AuthPrincipal, Depends(require_permission(Permission.READ_AI_INTEGRATION))
    ],
) -> None:
    """Require global observation authority because pools are shared across agents.

    Args:
        principal: Authenticated caller with effective AI integration read permission.

    Raises:
        HTTPException: If the caller lacks global observation authority.
    """
    if not has_global_read_permission(
        principal.role, principal.permissions, principal.permission_scope_version
    ):
        raise HTTPException(
            status.HTTP_403_FORBIDDEN, detail="Agent usage requires global read access"
        )


async def _verify_answer_link(
    repo: Repository,
    reporter: tuple[AuthPrincipal, AiAgentUsageRole],
    answer_public_id: str | None,
) -> datetime | None:
    """Accept an answer link only from the delegate that resolved the review.

    Research rounds have no durable authenticated author binding yet, so
    research telemetry may report current usage without attaching an answer.

    Args:
        repo: Repository for lookup of the immutable terminal review.
        reporter: Verified reporter identity and assigned role.
        answer_public_id: Canonical identifier supplied for answer-linked telemetry.

    Returns:
        The review's server-recorded resolution time, or None for a periodic report.

    Raises:
        HTTPException: If research linkage is unverified or the review is outside the reporter's scope.
    """
    if answer_public_id is None:
        return None
    principal, role = reporter
    if role == "research":
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Research answer linkage is unavailable",
        )
    review = await repo.get_ai_review(answer_public_id)
    if (
        review is None
        or review["status"] not in _ANSWERED_REVIEW_STATUSES
        or principal.delegate_public_id is None
        or review["responding_delegate_public_id"] != principal.delegate_public_id
        or review["resolved_at"] is None
    ):
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail="Answered review not found")
    return review["resolved_at"]


def _usage_reading(row: AiAgentUsageReportRow) -> AiAgentUsageReading:
    """Decode a stored report with server-owned identity and linkage fields.

    Args:
        row: An authenticated, persisted agent usage report.

    Returns:
        Fully validated reading in the shared REST schema.
    """
    return AiAgentUsageReading.model_validate_json(
        json.dumps(
            {
                **row["report"],
                "report_public_id": row["report_public_id"],
                "observed_at": row["observed_at"].isoformat(),
                "answer_public_id": row["answer_public_id"],
                "agent_public_id": row["agent_public_id"],
                "role": row["role"],
            }
        )
    )


@router.post("", openapi_extra=openapi_schema(AiAgentUsageReport))
async def record_ai_agent_usage_route(
    reporter: Annotated[tuple[AuthPrincipal, AiAgentUsageRole], Depends(_require_usage_reporter)],
    report: Annotated[AiAgentUsageReport, Depends(json_body(AiAgentUsageReport))],
    repo: Annotated[Repository, Depends(get_repository_dependency)],
    _csrf: Annotated[None, Depends(validate_csrf_token)] = None,
) -> AiAgentUsageReportReceipt:
    """Record a reading under the authenticated agent's idempotent report identifier.

    Args:
        report: Validated provider, model, quota windows and optional answer metadata.
        reporter: Verified reporter identity and assigned role.
        repo: Repository for answer ownership and report persistence.
        _csrf: Standard CSRF validation for the write route.

    Returns:
        A receipt distinguishing a newly recorded report from a retry.

    Raises:
        HTTPException: If an answer-linked report predates the accepted decision.
    """
    principal, role = reporter
    answer_public_id = str(report.answer_public_id) if report.answer_public_id else None
    answered_at = await _verify_answer_link(repo, reporter, answer_public_id)
    if answered_at is not None and report.observed_at < answered_at:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="An answer-linked report cannot predate the answer",
        )
    payload = cast(JsonObject, report.model_dump(mode="json"))
    payload["answered_at"] = answered_at.isoformat() if answered_at is not None else None
    recorded = await repo.insert_ai_agent_usage_report(
        {
            "agent_public_id": principal.user_public_id,
            "report_public_id": str(report.report_public_id),
            "role": role,
            "observed_at": report.observed_at,
            "answer_public_id": answer_public_id,
            "report": payload,
        }
    )
    return AiAgentUsageReportReceipt(report_public_id=report.report_public_id, recorded=recorded)


@router.get("", dependencies=[Depends(_require_global_usage_read)])
async def get_ai_agent_usage_overview_route(
    repo: Annotated[Repository, Depends(get_repository_dependency)],
) -> AiAgentUsageOverview:
    """Read the globally scoped subscription overview from bounded recent history.

    Args:
        repo: Repository for reading recent usage reports.

    Returns:
        Shared pool, model, forecast and signal-delivery status.
    """
    now = datetime.now(UTC)
    rows = await repo.list_ai_agent_usage_reports(
        since=now - _HISTORY_WINDOW, until=now, limit=_HISTORY_LIMIT
    )
    return project_ai_agent_usage([_usage_reading(row) for row in rows], now=now)


@router.get(
    "/answers/{role}/{answer_public_id}", dependencies=[Depends(_require_global_usage_read)]
)
async def get_ai_agent_usage_answer_route(
    role: AiAgentUsageRole,
    answer_public_id: UUID,
    repo: Annotated[Repository, Depends(get_repository_dependency)],
) -> AiAgentUsageAnswerResponse:
    """Read the stored usage metadata of one answer or return explicit unknown.

    Args:
        role: Role of the agent that answered.
        answer_public_id: Public identifier of the accepted answer.
        repo: Repository holding authenticated answer metadata.

    Returns:
        A known reading when linked, otherwise an explicit unknown status.
    """
    row = await repo.get_ai_agent_usage_report_for_answer(role, str(answer_public_id))
    if row is None:
        return AiAgentUsageAnswerResponse(status="unknown", reading=None)
    return AiAgentUsageAnswerResponse(status="known", reading=_usage_reading(row))
