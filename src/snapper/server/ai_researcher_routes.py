"""Create, inspect, and deactivate research-only AI principals."""

from datetime import UTC
from datetime import datetime
from typing import Annotated
from uuid import uuid7

from fastapi import APIRouter
from fastapi import Depends
from fastapi import HTTPException
from fastapi import Request
from fastapi import status

from snapper.api.schemas.ai_researchers import ResearcherCreatedResponse
from snapper.api.schemas.ai_researchers import ResearcherCreateRequest
from snapper.api.schemas.ai_researchers import ResearcherDeactivateRequest
from snapper.api.schemas.ai_researchers import ResearcherListResponse
from snapper.api.schemas.ai_researchers import ResearcherRead
from snapper.api.schemas.ai_researchers import ResearcherResponse
from snapper.application.ai_researchers.service import InvalidResearcherOwnerPrincipalError
from snapper.application.ai_researchers.service import ResearcherNotFoundError
from snapper.application.ai_researchers.service import ResearcherProliferationError
from snapper.application.ai_researchers.service import ResearcherService
from snapper.auth.dependencies import require_permission
from snapper.auth.dependencies import validate_csrf_token
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.permissions import has_effective_permission
from snapper.auth.domain.permissions import has_global_read_permission
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.auth.tokens import PermissionScopeError
from snapper.auth.tokens import get_token_manager
from snapper.auth.user_service import UserAuthorityConflictError
from snapper.auth.user_service import get_user_service
from snapper.config.ai_principal_limits import RESEARCHER_LIMIT
from snapper.config.ai_principal_limits import load_ai_principal_limit
from snapper.data.repository import Repository
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.server.ai_delegate_routes import require_ai_integration_enabled
from snapper.server.dependencies import get_repository_dependency
from snapper.server.json_body import json_body
from snapper.server.json_body import openapi_schema
from snapper.server.json_body import optional_json_body

router = APIRouter(prefix="/ai-researchers", tags=["ai-researchers"])

_REST_STREAM = "rest.control"
_RESEARCHER_NOT_FOUND = "Researcher not found"
_INVALID_PRINCIPAL = (
    "AI researcher provisioning requires an authenticated principal with a "
    "populated user_public_id. Re-login to obtain a current token."
)


def _build_service(repository: Repository) -> ResearcherService:
    """Build the researcher service for one route invocation.

    Args:
        repository: Request-scoped repository dependency.

    Returns:
        Researcher service using the shared token manager.
    """
    return ResearcherService(repository=repository, token_manager=get_token_manager())


@router.post("", openapi_extra=openapi_schema(ResearcherCreateRequest))
async def create_researcher(
    request: Request,
    body: Annotated[ResearcherCreateRequest, Depends(json_body(ResearcherCreateRequest))],
    owner: Annotated[
        AuthPrincipal,
        Depends(require_permission(Permission.MANAGE_AI_INTEGRATION)),
    ],
    repo: Annotated[Repository, Depends(get_repository_dependency)],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
    _flag: Annotated[None, Depends(require_ai_integration_enabled)] = None,
) -> ResearcherCreatedResponse:
    """Provision a research-only principal and return its token once.

    Args:
        request: FastAPI request carrying the REST provenance tracker.
        body: Validated researcher creation request envelope.
        owner: Authenticated operator or administrator creating the principal.
        repo: Repository dependency used for the atomic insert.
        _csrf: CSRF validation dependency.
        _flag: AI integration feature-gate dependency.

    Returns:
        Standard response envelope carrying the researcher and access token.

    Raises:
        HTTPException: If the owner identity is invalid, the requested token
            scope exceeds the researcher role, or the owner reached the
            researcher cap.
    """
    service = _build_service(repo)
    try:
        payload = await service.create_researcher(owner=owner, body=body.payload)
    except InvalidResearcherOwnerPrincipalError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=_INVALID_PRINCIPAL,
        ) from exc
    except PermissionScopeError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=str(exc),
        ) from exc
    except ResearcherProliferationError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc
    tracker: SequenceTracker = request.app.state.rest_tracker
    return ResearcherCreatedResponse(
        session_id=tracker.session_id,
        sequence_id=tracker.next_sequence(_REST_STREAM),
        public_id=str(uuid7()),
        timestamp=datetime.now(UTC),
        payload=payload,
    )


def _read_scope(owner: AuthPrincipal) -> tuple[str | None, bool]:
    """Resolve creator versus global read scope and whether to include the owner's limit."""
    if has_effective_permission(
        owner.role,
        owner.permissions,
        owner.permission_scope_version,
        Permission.MANAGE_AI_INTEGRATION,
    ):
        return owner.user_public_id, True
    if has_global_read_permission(owner.role, owner.permissions, owner.permission_scope_version):
        return None, False
    return owner.user_public_id, False


async def _get_researcher(
    service: ResearcherService, public_id: str, owner_public_id: str | None
) -> ResearcherRead:
    """Map researcher scope and lookup errors to HTTP responses."""
    try:
        return await service.get_researcher(public_id, owner_public_id)
    except InvalidResearcherOwnerPrincipalError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED, detail=_INVALID_PRINCIPAL
        ) from exc
    except ResearcherNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail=_RESEARCHER_NOT_FOUND
        ) from exc


def _researcher_response(request: Request, researcher: ResearcherRead) -> ResearcherResponse:
    """Wrap a researcher projection in a REST response envelope."""
    tracker: SequenceTracker = request.app.state.rest_tracker
    return ResearcherResponse(
        session_id=tracker.session_id,
        sequence_id=tracker.next_sequence(_REST_STREAM),
        public_id=str(uuid7()),
        timestamp=datetime.now(UTC),
        payload=researcher,
    )


@router.get("")
async def list_researchers(
    request: Request,
    owner: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_AI_INTEGRATION))],
    repo: Annotated[Repository, Depends(get_repository_dependency)],
    _flag: Annotated[None, Depends(require_ai_integration_enabled)] = None,
) -> ResearcherListResponse:
    """Return active researchers in the caller's read scope.

    Args:
        request: FastAPI request carrying the REST provenance tracker.
        owner: Authenticated caller with AI integration read permission.
        repo: Repository dependency used to read current rows.
        _flag: AI integration feature-gate dependency.

    Returns:
        Researcher list with the active limit for the creator's management view.
    """
    owner_public_id, can_manage = _read_scope(owner)
    try:
        researchers = await _build_service(repo).list_researchers(owner_public_id)
    except InvalidResearcherOwnerPrincipalError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED, detail=_INVALID_PRINCIPAL
        ) from exc
    active_limit = None
    if can_manage:
        async with repo.session() as session:
            active_limit = await load_ai_principal_limit(session, RESEARCHER_LIMIT)
    tracker: SequenceTracker = request.app.state.rest_tracker
    return ResearcherListResponse(
        session_id=tracker.session_id,
        sequence_id=tracker.next_sequence(_REST_STREAM),
        public_id=str(uuid7()),
        timestamp=datetime.now(UTC),
        payload=researchers,
        count=len(researchers),
        active_limit=active_limit,
    )


@router.get("/{researcher_public_id}", responses={404: {"description": _RESEARCHER_NOT_FOUND}})
async def get_researcher(
    request: Request,
    researcher_public_id: str,
    owner: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_AI_INTEGRATION))],
    repo: Annotated[Repository, Depends(get_repository_dependency)],
    _flag: Annotated[None, Depends(require_ai_integration_enabled)] = None,
) -> ResearcherResponse:
    """Return one active researcher in the caller's read scope.

    Args:
        request: FastAPI request carrying the REST provenance tracker.
        researcher_public_id: Stable identifier of the researcher.
        owner: Authenticated caller with AI integration read permission.
        repo: Repository dependency used to read the current row.
        _flag: AI integration feature-gate dependency.

    Returns:
        Single-researcher response envelope.
    """
    owner_public_id, _ = _read_scope(owner)
    researcher = await _get_researcher(_build_service(repo), researcher_public_id, owner_public_id)
    return _researcher_response(request, researcher)


@router.post(
    "/{researcher_public_id}/deactivate",
    dependencies=[Depends(validate_csrf_token), Depends(require_ai_integration_enabled)],
    openapi_extra=openapi_schema(ResearcherDeactivateRequest, required=False),
    responses={404: {"description": _RESEARCHER_NOT_FOUND}},
)
async def deactivate_researcher(
    request: Request,
    researcher_public_id: str,
    body: Annotated[
        ResearcherDeactivateRequest | None,
        Depends(optional_json_body(ResearcherDeactivateRequest)),
    ],
    owner: Annotated[AuthPrincipal, Depends(require_permission(Permission.MANAGE_AI_INTEGRATION))],
    repo: Annotated[Repository, Depends(get_repository_dependency)],
) -> ResearcherResponse:
    """Revoke an owned researcher through the shared user deactivation and audit flow.

    Args:
        request: FastAPI request carrying the REST provenance tracker.
        researcher_public_id: Stable identifier of the researcher to deactivate.
        body: Optional envelope containing the audit reason.
        owner: Authenticated creator with AI integration management permission.
        repo: Repository dependency used to verify ownership.

    Returns:
        Deactivated researcher projection with no live token expiry.
    """
    researcher = await _get_researcher(
        _build_service(repo), researcher_public_id, owner.user_public_id
    )
    reason = body.payload.reason if body is not None else None
    try:
        success = await get_user_service().deactivate_user(researcher_public_id, reason)
    except UserAuthorityConflictError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    if not success:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=_RESEARCHER_NOT_FOUND)
    return _researcher_response(
        request, researcher.model_copy(update={"is_active": False, "token_expires_at": None})
    )
