"""Owner browser REST routes for live manual futures keeper open/close requests.

These routes expose the durable ``futures_keeper_requests`` workflow strictly to an
active human owner browser session holding ``operate:futures_keeper_live``:

- Every request carrying an ``Authorization`` header is refused with HTTP 403 before
  authentication runs (rejecting Bearer, PAT, and MCP OAuth callers).
- Cookie-authenticated sessions are verified against the database, checked for active
  non-delegate human owner status, and protected by CSRF validation on mutations.
- Live open and close mutations stay disabled by default until
  ``futures_keeper_owner_web_enabled`` is explicitly set to literal ``True`` after the
  operator drill passes.
- Durable commit returns HTTP 202; validation, stale binding, strategy conflict, halt,
  active-slot, and idempotency mismatches return HTTP 409; uncertain database outcomes
  return HTTP 503 without ever claiming refusal.
"""

from collections.abc import Sequence
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from decimal import InvalidOperation
from typing import Annotated
from typing import Final
from typing import NamedTuple
from typing import cast
from uuid import UUID

from fastapi import APIRouter
from fastapi import Depends
from fastapi import Header
from fastapi import HTTPException
from fastapi import Query
from fastapi import Request
from fastapi import Response
from fastapi import status
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError

from snapper.api.schemas.futures_keeper import FuturesKeeperBindingView
from snapper.api.schemas.futures_keeper import FuturesKeeperConfirmation
from snapper.api.schemas.futures_keeper import FuturesKeeperContractPreview
from snapper.api.schemas.futures_keeper import FuturesKeeperLiveCloseBody
from snapper.api.schemas.futures_keeper import FuturesKeeperLiveCloseTerms
from snapper.api.schemas.futures_keeper import FuturesKeeperLiveOpenBody
from snapper.api.schemas.futures_keeper import FuturesKeeperLiveOpenTerms
from snapper.api.schemas.futures_keeper import FuturesKeeperOwnerStateResponse
from snapper.api.schemas.futures_keeper import FuturesKeeperRequestReceiptResponse
from snapper.api.schemas.futures_keeper import FuturesKeeperRequestView
from snapper.api.schemas.futures_keeper import KeeperContractName
from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.database import LiveManualRequest
from snapper.application.futures_keeper.database import current_user_can_operate_keeper
from snapper.application.futures_keeper.requests import configured_keeper_limits
from snapper.application.futures_keeper.requests import keeper_realized_loss_obstacle
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_OWNER_WEB_ENABLED
from snapper.application.futures_keeper.settings import OWNER_REFERENCE_MAX_AGE
from snapper.application.futures_keeper.settings import KeeperInstructions
from snapper.application.futures_keeper.settings import is_owner_web_enabled
from snapper.application.futures_keeper.settings import is_strategy_window_active
from snapper.application.futures_keeper.settings import next_strategy_reservation_start
from snapper.application.futures_keeper.settings import read_target
from snapper.application.services.settings import SettingsService
from snapper.auth.dependencies import enforce_permission
from snapper.auth.dependencies import validate_csrf_token
from snapper.auth.domain.permissions import Permission
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.auth.tokens import TOKEN_TYPE_ACCESS
from snapper.auth.tokens import get_token_manager
from snapper.config.settings import get_settings
from snapper.config.settings import get_settings_with_service
from snapper.core.futures_keeper_loss import KeeperLossObstacle
from snapper.core.futures_keeper_requests import MAX_REQUEST_KEY_LENGTH
from snapper.core.futures_keeper_requests import REQUEST_ACCOUNT_ACTIVE
from snapper.core.futures_keeper_requests import REQUEST_CLOSE_ALREADY_ACTIVE
from snapper.core.futures_keeper_requests import REQUEST_IDEMPOTENCY_CONFLICT
from snapper.core.futures_keeper_requests import REQUEST_NEVER_ACCEPTED
from snapper.core.futures_keeper_requests import STRATEGY_CONFLICT_REASON
from snapper.core.futures_keeper_requests import KeeperAccountBinding
from snapper.core.futures_keeper_requests import KeeperRequestStoreError
from snapper.core.futures_keeper_requests import KeeperRequestValidationError
from snapper.core.futures_keeper_requests import NewKeeperCloseRequest
from snapper.core.futures_keeper_requests import NewKeeperOpenRequest
from snapper.core.futures_keeper_requests import canonical_uuid
from snapper.core.futures_target_keeper import KEEPER_CONTRACTS
from snapper.core.futures_target_keeper import MAX_VALUE_USD
from snapper.core.futures_target_keeper import TEST_DURATION
from snapper.core.futures_target_keeper import TEST_PATIENCE
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.futures_target_keeper import total_result
from snapper.core.json_types import JsonObject
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.types import TradeSideEnum
from snapper.data.models import User
from snapper.data.models import where_current_revision
from snapper.data.repository import Repository
from snapper.interface.websocket.helpers import build_allowed_origins
from snapper.server.dependencies import get_repository_dependency
from snapper.server.futures_keeper_confirmation import confirmation_expiry
from snapper.server.futures_keeper_confirmation import confirmation_has_ended
from snapper.server.futures_keeper_confirmation import issue_confirmation

router = APIRouter(prefix="/futures-keeper/live", tags=["futures-keeper"])

_Repository = Annotated[Repository, Depends(get_repository_dependency)]
_MAX_FUTURE_SKEW: Final[timedelta] = timedelta(seconds=30)
_PREVIEW_WALLET: Final[str] = str(UUID(int=0))
_NO_STORE: Final[str] = "private, no-store"
_LOSS_OBSTACLE_MESSAGES: Final[dict[KeeperLossObstacle, str]] = {
    "loss_foreign_position": "A futures position was opened outside the keeper",
    "loss_account_mismatch": "The futures account does not match the loss guard",
    "loss_limit_reached": "Futures keeper live loss limit has been reached",
    "loss_result_unknown": "The futures loss result is unknown",
}


class _Refusal(NamedTuple):
    """Why no opening is accepted now, with the code that the opening route answers."""

    code: str
    message: str


def _clock() -> datetime:
    """Return the current aware UTC timestamp."""
    return datetime.now(UTC)


def _conflict(error_code: str, message: str) -> HTTPException:
    """Build a structured HTTP 409 conflict exception without leaking secrets."""
    return HTTPException(
        status_code=status.HTTP_409_CONFLICT,
        detail={"error_code": error_code, "message": message},
    )


def _unavailable(exc: Exception) -> HTTPException:
    """Build a structured HTTP 503 exception when durable outcome is uncertain."""
    return HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail={
            "error_code": "request_outcome_unknown",
            "message": f"Database unavailable ({type(exc).__name__}); check request status before retrying",
        },
    )


def _settings_service(request: Request) -> SettingsService:
    """Resolve the initialized ``SettingsService`` from ``app.state`` or fail closed with 503."""
    service = getattr(request.app.state, "settings_service", None)
    if service is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={
                "error_code": "settings_unavailable",
                "message": "Settings service is not initialized",
            },
        )
    return cast(SettingsService, service)


async def _require_owner_browser_session(
    request: Request,
    repo: _Repository,
) -> AuthPrincipal:
    """Admit only an active human owner browser session holding ``operate:futures_keeper_live``.

    Rejects every request with an ``Authorization`` header BEFORE token verification,
    rejects missing/invalid cookies, delegates, inactive users, and non-owner roles.

    Args:
        request: Active FastAPI request.
        repo: Configured repository for DB-backed token and user checks.

    Returns:
        Verified owner :class:`AuthPrincipal`.

    Raises:
        HTTPException: 403 for Authorization headers, delegates, or missing owner permission;
            401 for missing or invalid browser session cookies.
    """
    if "authorization" in request.headers:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={
                "error_code": "bearer_forbidden",
                "message": "Bearer authentication is not permitted on owner futures keeper routes",
            },
        )
    access_token = request.cookies.get("access_token")
    if not access_token:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Owner browser session cookie required",
        )
    token_data = await get_token_manager().verify_token_with_db(
        access_token,
        repo,
        expected_token_type=TOKEN_TYPE_ACCESS,
    )
    if token_data is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or expired browser session",
        )
    if not token_data.user_public_id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Owner browser session requires a durable user identity",
        )
    delegate_row = await repo.get_ai_delegate_by_user_public_id(token_data.user_public_id)
    if delegate_row is not None:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Delegates cannot access owner futures keeper routes",
        )
    async with repo.session() as session:
        user_row = await session.scalar(
            select(User)
            .where(
                User.public_id == token_data.user_public_id,
                where_current_revision(User.known_to),
            )
            .limit(1)
        )
    if not current_user_can_operate_keeper(user_row):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Active human owner user required",
        )
    principal = AuthPrincipal(
        username=token_data.username,
        role=token_data.role,
        user_public_id=token_data.user_public_id,
        operator_public_ids=token_data.operator_public_ids,
        operator_membership_public_ids=token_data.operator_membership_public_ids,
        primary_operator_public_id=token_data.primary_operator_public_id,
        active_wallet_public_id=token_data.active_wallet_public_id,
        permissions=token_data.permissions,
        permission_scope_version=token_data.permission_scope_version,
        delegate_public_id=None,
    )
    enforce_permission(principal, Permission.OPERATE_FUTURES_KEEPER_LIVE)
    request.state.user = principal
    request.state.token_data = token_data
    return principal


_OwnerPrincipal = Annotated[AuthPrincipal, Depends(_require_owner_browser_session)]


def _parse_iso_utc(raw: str, label: str) -> datetime:
    """Parse a required timezone-aware ISO-8601 timestamp into UTC."""
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"{label} must be a valid ISO-8601 timestamp",
        ) from exc
    if parsed.tzinfo is None:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"{label} must include a timezone offset",
        )
    return parsed.astimezone(UTC)


def _parse_decimal(raw: str, label: str) -> Decimal:
    """Parse exact finite decimal text, refusing malformed or non-finite inputs with HTTP 422."""
    try:
        value = Decimal(raw)
    except InvalidOperation as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"{label} must be valid decimal text",
        ) from exc
    if not value.is_finite():
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"{label} must be finite decimal text",
        )
    return value


def _binding_view(binding: KeeperAccountBinding) -> FuturesKeeperBindingView:
    """Project a verified :class:`KeeperAccountBinding` to its safe API response."""
    return FuturesKeeperBindingView(
        wallet_public_id=binding.wallet_public_id,
        native_account_id=binding.native_account_id,
        environment=binding.environment,
        credential_public_id=binding.credential_public_id,
        credential_timestamp=binding.credential_timestamp,
        identity_proof_public_id=binding.identity_proof_public_id,
    )


def _request_view(row: LiveManualRequest) -> FuturesKeeperRequestView:
    """Project a detached :class:`LiveManualRequest` to its safe API response."""
    return FuturesKeeperRequestView(
        public_id=row.public_id,
        parent_open_public_id=row.parent_open_public_id,
        wallet_public_id=row.wallet_public_id,
        native_account_id=row.native_account_id,
        environment=row.environment,
        credential_public_id=row.credential_public_id,
        credential_timestamp=row.credential_timestamp,
        identity_proof_public_id=row.identity_proof_public_id,
        mode=row.mode,
        instrument=cast(KeeperContractName, row.instrument),
        action=row.action,
        side=None if row.side is None else row.side.value,
        size=None if row.size is None else str(row.size),
        reference_price=None if row.reference_price is None else str(row.reference_price),
        reference_price_at=row.reference_price_at,
        trading_day=row.trading_day,
        round_number=row.round_number,
        status=row.status,
        refusal_code=row.refusal_code,
        close_blocked=row.close_blocked
        and row.status in ("queued", "claimed", "venue_unknown", "open", "closing"),
        created_at=row.created_at,
        expires_at=row.expires_at,
        claimed_at=row.claimed_at,
        opened_at=row.opened_at,
        resolved_at=row.resolved_at,
    )


def _wallet_live_result(
    records_by_scope: dict[KeeperScope, list[KeeperRecord]], wallet_id: str
) -> Decimal:
    """Sum realized USD results across all live keeper rounds belonging to ``wallet_id``."""
    return sum(
        (
            total_result(read_rounds(recs))
            for rec_scope, recs in records_by_scope.items()
            if rec_scope.wallet_public_id == wallet_id
        ),
        Decimal(0),
    )


def _platform_refusal(instructions: KeeperInstructions) -> _Refusal | None:
    """Name the first platform condition that blocks the live openings of every wallet."""
    if instructions.obstacle == "the stop is set":
        return _Refusal(LIVE_HALT_LATCHED, "Live trading halt is currently latched")
    if not instructions.allows("live"):
        return _Refusal("switch_off", "Futures keeper live switch is not enabled")
    if instructions.obstacle is not None:
        return _Refusal("live_trading_disabled", instructions.obstacle)
    if instructions.input_unreadable:
        return _Refusal("instructions_unreadable", "The keeper instructions could not be read")
    return None


async def _wallet_loss_refusal(
    tables: KeeperTables,
    instructions: KeeperInstructions,
    wallet: str,
    wallet_result: Decimal,
    now: datetime,
) -> _Refusal | None:
    """Use the durable wallet guard and applicable realized loss limit without venue I/O."""
    try:
        limits = configured_keeper_limits(instructions, "live")
    except ValueError as exc:
        return _Refusal("bad_settings", f"Invalid target settings: {exc}")
    loss = await tables.read_loss_state(wallet, "live")
    rate = await tables.read_loss_usd_rate(now)
    code = keeper_realized_loss_obstacle(loss, wallet_result, limits, rate)
    return None if code is None else _Refusal(code, _LOSS_OBSTACLE_MESSAGES[code])


async def _preview_loss_refusal(
    tables: KeeperTables,
    instructions: KeeperInstructions,
    wallet: str,
    wallet_result: Decimal,
    now: datetime,
) -> _Refusal | None:
    """Block openings on an unreadable guard, but keep the open requests visible and closable."""
    try:
        return await _wallet_loss_refusal(tables, instructions, wallet, wallet_result, now)
    except (TimeoutError, SQLAlchemyError):
        return _Refusal("loss_result_unknown", "The futures loss guard could not be read")


def _contract_preview(
    instrument: KeeperContractName,
    instructions: KeeperInstructions,
    rounds: Sequence[KeeperRound],
    loss_limit_reached: bool,
    now: datetime,
) -> FuturesKeeperContractPreview:
    """Build the sizing, timing, loss-limit, and strategy-priority preview for one contract."""
    contract = KEEPER_CONTRACTS[instrument]
    scope = KeeperScope(_PREVIEW_WALLET, "live", instrument)
    has_open = any(not item.is_over for item in rounds)
    target_error: str | None = None
    target = None
    try:
        target = read_target(instructions.targets, scope)
    except ValueError as exc:
        target_error = str(exc)
    strategy_active = target is not None and is_strategy_window_active(target, now)
    next_reservation = None if target is None else next_strategy_reservation_start(target, now)
    return FuturesKeeperContractPreview(
        instrument=instrument,
        configured=target is not None,
        strategy_window_active=strategy_active,
        next_strategy_reservation_at=next_reservation,
        has_open_round=has_open,
        allowable_directions=["buy", "sell"],
        step_size=str(contract.step),
        max_size=str(contract.max_size),
        max_notional_usd=str(MAX_VALUE_USD),
        max_hold_minutes=int(TEST_DURATION.total_seconds() // 60),
        max_valid_seconds=int(TEST_PATIENCE.total_seconds()),
        plan_value_usd=None if target is None else str(target.plan.value_usd),
        equity_floor_usd=None if target is None else str(target.plan.equity_floor_usd),
        loss_limit_usd=None if target is None else str(target.plan.loss_limit_usd),
        loss_limit_reached=target is not None and loss_limit_reached,
        target_error=target_error,
    )


async def _require_web_enabled(settings_service: SettingsService) -> None:
    """Fail closed with HTTP 403 unless ``futures_keeper_owner_web_enabled`` is literal True."""
    try:
        raw = await settings_service.get_setting_fresh(FUTURES_KEEPER_OWNER_WEB_ENABLED)
    except (TimeoutError, SQLAlchemyError) as exc:
        raise _unavailable(exc) from exc
    if not is_owner_web_enabled(raw):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={
                "error_code": "owner_web_disabled",
                "message": (
                    "Owner browser futures keeper openings are disabled until the "
                    "operator drill passes"
                ),
            },
        )


async def _verify_pinned_binding(
    tables: KeeperTables,
    wallet_public_id: str,
    credential_public_id: str,
    credential_timestamp: datetime,
    identity_proof_public_id: str,
) -> KeeperAccountBinding:
    """Resolve current live account binding and require exact match with the previewed pin."""
    try:
        binding = await tables.resolve_live_binding(wallet_public_id=wallet_public_id)
    except KeeperRequestStoreError as exc:
        raise _conflict(exc.code, str(exc)) from exc
    except (TimeoutError, SQLAlchemyError) as exc:
        raise _unavailable(exc) from exc
    if (
        binding.credential_public_id != credential_public_id
        or binding.credential_timestamp != credential_timestamp
        or binding.identity_proof_public_id != identity_proof_public_id
    ):
        raise _conflict(
            "binding_stale",
            "Live Kraken Futures account binding changed since preview; refresh state first",
        )
    return binding


async def _check_open_readiness(
    tables: KeeperTables,
    binding: KeeperAccountBinding,
    instrument: KeeperContractName,
    now: datetime,
) -> None:
    """Enforce switch, halt, target validity, strategy priority, and loss limit before enqueue."""
    try:
        instructions = await tables.read_instructions()
        records_by_scope = await tables.load("live")
    except (TimeoutError, SQLAlchemyError) as exc:
        raise _unavailable(exc) from exc
    if instructions.input_unreadable:
        raise _unavailable(TimeoutError("Keeper instructions are unavailable"))
    refusal = _platform_refusal(instructions)
    if refusal is not None:
        raise _conflict(*refusal)
    scope = KeeperScope(binding.wallet_public_id, "live", instrument)
    try:
        target = read_target(instructions.targets, scope)
    except ValueError as exc:
        raise _conflict("bad_settings", f"Invalid target settings: {exc}") from exc
    if target is None:
        raise _conflict("bad_settings", f"No target configured for {instrument}")
    rounds = read_rounds(records_by_scope.get(scope, []))
    if any(not item.is_over for item in rounds) or is_strategy_window_active(target, now):
        raise _conflict(
            STRATEGY_CONFLICT_REASON,
            "Strategy priority window or an active round blocks manual opens right now",
        )
    wallet = binding.wallet_public_id
    try:
        refusal = await _wallet_loss_refusal(
            tables, instructions, wallet, _wallet_live_result(records_by_scope, wallet), now
        )
    except (TimeoutError, SQLAlchemyError) as exc:
        raise _unavailable(exc) from exc
    if refusal is not None:
        raise _conflict(*refusal)


def _match_open_replay(
    prior: LiveManualRequest,
    body: FuturesKeeperLiveOpenBody,
    size: Decimal,
) -> LiveManualRequest:
    """Return ``prior`` on exact open payload match or raise HTTP 409 idempotency conflict."""
    expected_valid_for = timedelta(seconds=body.valid_for_seconds)
    if (
        prior.action == "open"
        and prior.mode == "live"
        and prior.wallet_public_id == body.wallet_public_id
        and prior.instrument == body.instrument
        and prior.side is not None
        and prior.side.value == body.side
        and prior.size == size
        and prior.reference_price == _parse_decimal(body.reference_price, "reference_price")
        and prior.reference_price_at
        == _parse_iso_utc(body.reference_price_at, "reference_price_at")
        and prior.credential_public_id == body.credential_public_id
        and prior.credential_timestamp
        == _parse_iso_utc(body.credential_timestamp, "credential_timestamp")
        and prior.identity_proof_public_id == body.identity_proof_public_id
        and prior.expires_at is not None
        and (prior.expires_at - prior.created_at) == expected_valid_for
    ):
        return prior
    raise _conflict(
        REQUEST_IDEMPOTENCY_CONFLICT,
        "idempotency_key was already used with a different open request payload",
    )


def _match_close_replay(
    prior: LiveManualRequest,
    body: FuturesKeeperLiveCloseBody,
) -> LiveManualRequest:
    """Return ``prior`` on exact close payload match or raise HTTP 409 idempotency conflict."""
    if (
        prior.action == "close"
        and prior.mode == "live"
        and prior.wallet_public_id == body.wallet_public_id
        and prior.parent_open_public_id == body.parent_open_public_id
    ):
        return prior
    raise _conflict(
        REQUEST_IDEMPOTENCY_CONFLICT,
        "idempotency_key was already used with a different close request payload",
    )


def _no_store(response: Response) -> None:
    """Keep private readiness, confirmation proofs and owner receipts out of HTTP caches."""
    response.headers["Cache-Control"] = _NO_STORE


@router.get("/state", dependencies=[Depends(_no_store)])
async def get_futures_keeper_owner_state(
    request: Request,
    repo: _Repository,
    owner: _OwnerPrincipal,
    wallet_public_id: Annotated[UUID | None, Query()] = None,
) -> FuturesKeeperOwnerStateResponse:
    """Return owner readiness, verified account binding, contract previews, and active requests.

    Args:
        request: Active FastAPI request carrying ``settings_service`` on ``app.state``.
        repo: Configured database repository.
        owner: Verified active human owner browser principal.
        wallet_public_id: Optional target wallet UUID when multiple live futures wallets exist.

    Returns:
        :class:`FuturesKeeperOwnerStateResponse` without credentials or secrets.
    """
    settings_service = _settings_service(request)
    tables = KeeperTables(repo, settings_service)
    now = _clock()
    wallet_id = None if wallet_public_id is None else str(wallet_public_id)
    try:
        web_enabled = is_owner_web_enabled(
            await settings_service.get_setting_fresh(FUTURES_KEEPER_OWNER_WEB_ENABLED)
        )
        instructions = await tables.read_instructions()
        records_by_scope = await tables.load("live")
    except (TimeoutError, SQLAlchemyError) as exc:
        raise _unavailable(exc) from exc

    binding: KeeperAccountBinding | None = None
    binding_error: str | None = None
    try:
        binding = await tables.resolve_live_binding(wallet_public_id=wallet_id)
    except KeeperRequestStoreError as exc:
        binding_error = str(exc)
    except (TimeoutError, SQLAlchemyError) as exc:
        raise _unavailable(exc) from exc

    assert owner.user_public_id is not None
    try:
        active_rows = await tables.list_active_live_requests(
            wallet_id, actor_user_public_id=owner.user_public_id
        )
        latest_row = await tables.latest_live_request_for_wallet(
            wallet_id, actor_user_public_id=owner.user_public_id
        )
    except (TimeoutError, SQLAlchemyError) as exc:
        raise _unavailable(exc) from exc

    preview_wallet = _PREVIEW_WALLET if binding is None else binding.wallet_public_id
    wallet_result = None
    loss_refusal = None
    if binding is not None:
        wallet_result = _wallet_live_result(records_by_scope, preview_wallet)
        loss_refusal = await _preview_loss_refusal(
            tables, instructions, preview_wallet, wallet_result, now
        )
    refusal = _platform_refusal(instructions) or loss_refusal
    previews = [
        _contract_preview(
            cast(KeeperContractName, name),
            instructions,
            read_rounds(records_by_scope.get(KeeperScope(preview_wallet, "live", name), [])),
            loss_refusal is not None and loss_refusal.code == "loss_limit_reached",
            now,
        )
        for name in KEEPER_CONTRACTS
    ]
    return FuturesKeeperOwnerStateResponse(
        web_enabled=web_enabled,
        switch=instructions.switch,
        live_obstacle=None if refusal is None else refusal.message,
        live_obstacle_code=None if refusal is None else refusal.code,
        binding=None if binding is None else _binding_view(binding),
        binding_error=binding_error,
        wallet_result_usd=None if wallet_result is None else str(wallet_result),
        contracts=previews,
        active_requests=[_request_view(row) for row in active_rows],
        latest_request=None if latest_row is None else _request_view(latest_row),
        server_time=now,
    )


def _request_not_found() -> HTTPException:
    """Treat missing and out-of-scope durable requests identically."""
    return HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail="Live futures keeper request not found",
        headers={"Cache-Control": _NO_STORE},
    )


def _request_never_accepted() -> HTTPException:
    """Settle a lost submission for good, unlike a 404, which can come before its commit."""
    return HTTPException(
        status_code=status.HTTP_410_GONE,
        detail={
            "error_code": REQUEST_NEVER_ACCEPTED,
            "message": "The request was never accepted, and its confirmation has expired",
        },
        headers={"Cache-Control": _NO_STORE},
    )


def _require_write_origin(request: Request) -> None:
    """Accept an allowed browser Origin, or an allowed Referer when Origin is absent."""
    settings = get_settings_with_service(_settings_service(request))
    allowed = build_allowed_origins(settings, settings.server_port)
    origin = request.headers.get("origin")
    referer = request.headers.get("referer", "")
    valid = (
        origin in allowed
        if origin is not None
        else any(referer == base or referer.startswith(base + "/") for base in allowed)
    )
    if not valid:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Invalid browser origin")


_WRITES = [
    Depends(_require_owner_browser_session),
    Depends(_require_write_origin),
    Depends(validate_csrf_token),
    Depends(_no_store),
]


def _confirmation_secret() -> str:
    """Read the deployment's root key for purpose-separated intent signing."""
    return get_settings().master_password


def _verify_confirmation(
    owner: str,
    terms: FuturesKeeperLiveOpenTerms | FuturesKeeperLiveCloseTerms,
    key: str,
    proof: str,
) -> datetime:
    """Verify signed consent and return the deadline for a new durable insert."""
    expires_at = confirmation_expiry(_confirmation_secret(), owner, terms, key, proof)
    if expires_at is None:
        raise _conflict(
            "confirmation_invalid", "The confirmation does not match the owner and terms"
        )
    return expires_at


async def _prepare_open(
    tables: KeeperTables, terms: FuturesKeeperLiveOpenTerms, owner: str, key: str
) -> NewKeeperOpenRequest:
    """Validate opening consent terms against current readiness and exact wallet binding."""
    now = _clock()
    price_at = _parse_iso_utc(terms.reference_price_at, "reference_price_at")
    if price_at < now - OWNER_REFERENCE_MAX_AGE or price_at > now + _MAX_FUTURE_SKEW:
        raise _conflict(
            "stale_reference_price",
            "The supplied reference price timestamp is outside the permitted time window",
        )
    binding = await _verify_pinned_binding(
        tables,
        terms.wallet_public_id,
        terms.credential_public_id,
        _parse_iso_utc(terms.credential_timestamp, "credential_timestamp"),
        terms.identity_proof_public_id,
    )
    await _check_open_readiness(tables, binding, terms.instrument, now)
    try:
        return NewKeeperOpenRequest(
            binding=binding,
            requested_by_user_public_id=owner,
            mode="live",
            instrument=terms.instrument,
            side=TradeSideEnum(terms.side),
            size=_parse_decimal(terms.size, "size"),
            reference_price=_parse_decimal(terms.reference_price, "reference_price"),
            reference_price_at=price_at,
            idempotency_key=key,
            valid_for=timedelta(seconds=terms.valid_for_seconds),
            browser_open=True,
        )
    except KeeperRequestStoreError as exc:
        raise _conflict(exc.code, str(exc)) from exc


async def _prepare_close(
    tables: KeeperTables, terms: FuturesKeeperLiveCloseTerms, owner: str
) -> KeeperAccountBinding:
    """Require the exact owned opening and a current binding to its original account."""
    parent = await tables.get_live_request(terms.parent_open_public_id, actor_user_public_id=owner)
    if (
        parent is None
        or parent.wallet_public_id != terms.wallet_public_id
        or parent.action != "open"
    ):
        raise _request_not_found()
    if parent.status != "open":
        raise _conflict("request_close_target_not_open", "The originating request is not open")
    try:
        binding = await tables.resolve_live_binding(wallet_public_id=terms.wallet_public_id)
    except KeeperRequestStoreError as exc:
        raise _conflict(
            exc.code, "Restore a verified credential for the opening's account and environment"
        ) from exc
    if (binding.native_account_id, binding.environment) != (
        parent.native_account_id,
        parent.environment,
    ):
        raise _conflict(
            "request_close_target_mismatch",
            "Restore a verified credential for the opening's account and environment",
        )
    return binding


async def _active_conflict(
    tables: KeeperTables,
    request: NewKeeperOpenRequest | NewKeeperCloseRequest,
    error: KeeperRequestStoreError,
) -> HTTPException:
    """Include the active receipt only if it matches the locked account scope and owner."""
    if error.code not in (REQUEST_ACCOUNT_ACTIVE, REQUEST_CLOSE_ALREADY_ACTIVE):
        return _conflict(error.code, str(error))
    binding = request.binding
    rows = await tables.list_active_live_requests(
        binding.wallet_public_id, actor_user_public_id=request.requested_by_user_public_id
    )
    detail: JsonObject = {"error_code": error.code, "message": str(error)}
    for row in rows:
        if _same_active_receipt(row, request):
            detail["request"] = cast(JsonObject, _request_view(row).model_dump(mode="json"))
            break
    return HTTPException(status_code=status.HTTP_409_CONFLICT, detail=detail)


def _same_active_receipt(
    row: LiveManualRequest, request: NewKeeperOpenRequest | NewKeeperCloseRequest
) -> bool:
    """Match the account and kind of active receipt that blocked this write."""
    binding = request.binding
    if (row.native_account_id, row.environment) != (binding.native_account_id, binding.environment):
        return False
    if isinstance(request, NewKeeperOpenRequest):
        return row.action == "open"
    return row.parent_open_public_id == request.parent_open_public_id


@router.post("/open/confirmation", dependencies=_WRITES)
async def prepare_futures_keeper_live_open(
    terms: FuturesKeeperLiveOpenTerms, request: Request, repo: _Repository, owner: _OwnerPrincipal
) -> FuturesKeeperConfirmation:
    """Issue a short-lived real-money confirmation for the specified opening terms.

    Args:
        terms: The exact opening terms and pinned preview binding.
        request: Browser request carrying the app's settings service.
        repo: Configured database repository.
        owner: Authenticated active human owner.

    Returns:
        The server-issued confirmation and its two-minute expiry.
    """
    assert owner.user_public_id is not None
    settings = _settings_service(request)
    await _require_web_enabled(settings)
    issued = issue_confirmation(_confirmation_secret(), owner.user_public_id, terms, _clock())
    await _prepare_open(
        KeeperTables(repo, settings), terms, owner.user_public_id, issued.idempotency_key
    )
    return issued


@router.post("/close/confirmation", dependencies=_WRITES)
async def prepare_futures_keeper_live_close(
    terms: FuturesKeeperLiveCloseTerms, request: Request, repo: _Repository, owner: _OwnerPrincipal
) -> FuturesKeeperConfirmation:
    """Issue a confirmation for a single owned reduce-only close, including while openings are off.

    Args:
        terms: The wallet and exact originating opening UUID.
        request: Browser request carrying the app's settings service.
        repo: Configured database repository.
        owner: Authenticated active human owner.

    Returns:
        The server-issued confirmation and its two-minute expiry.
    """
    assert owner.user_public_id is not None
    try:
        await _prepare_close(
            KeeperTables(repo, _settings_service(request)), terms, owner.user_public_id
        )
    except (TimeoutError, SQLAlchemyError) as exc:
        raise _unavailable(exc) from exc
    return issue_confirmation(_confirmation_secret(), owner.user_public_id, terms, _clock())


@router.post("/open", status_code=status.HTTP_202_ACCEPTED, dependencies=_WRITES)
async def submit_futures_keeper_live_open(
    body: FuturesKeeperLiveOpenBody, request: Request, repo: _Repository, owner: _OwnerPrincipal
) -> FuturesKeeperRequestReceiptResponse:
    """Commit one opening with verified owner consent, or return its existing durable receipt.

    Args:
        body: Opening terms, signed confirmation and explicit real-money consent.
        request: Browser request carrying the app's settings service.
        repo: Configured database repository.
        owner: Authenticated active human owner.

    Returns:
        The durable opening receipt, including replay of an existing request.
    """
    assert owner.user_public_id is not None
    settings = _settings_service(request)
    terms = FuturesKeeperLiveOpenTerms.model_validate(
        body.model_dump(exclude={"idempotency_key", "confirmation_proof", "confirmed_real_money"})
    )
    expires = _verify_confirmation(
        owner.user_public_id, terms, body.idempotency_key, body.confirmation_proof
    )
    tables = KeeperTables(repo, settings)
    try:
        prior = await tables.find_live_request_by_idempotency_key(
            owner.user_public_id, body.idempotency_key
        )
        if prior is not None:
            return FuturesKeeperRequestReceiptResponse(
                request=_request_view(
                    _match_open_replay(prior, body, _parse_decimal(body.size, "size"))
                )
            )
        await _require_web_enabled(settings)
        opening = await _prepare_open(tables, terms, owner.user_public_id, body.idempotency_key)
        try:
            stored = await tables.enqueue_live_open(opening, expires_at=expires, clock=_clock)
        except KeeperRequestStoreError as exc:
            raise await _active_conflict(tables, opening, exc) from exc
    except (TimeoutError, SQLAlchemyError) as exc:
        raise _unavailable(exc) from exc
    return FuturesKeeperRequestReceiptResponse(
        request=_request_view(_match_open_replay(stored, body, opening.size))
    )


@router.post("/close", status_code=status.HTTP_202_ACCEPTED, dependencies=_WRITES)
async def submit_futures_keeper_live_close(
    body: FuturesKeeperLiveCloseBody, request: Request, repo: _Repository, owner: _OwnerPrincipal
) -> FuturesKeeperRequestReceiptResponse:
    """Commit one scoped reduce-only close with verified owner consent.

    Args:
        body: Owned opening handle, signed confirmation and explicit close consent.
        request: Browser request carrying the app's settings service.
        repo: Configured database repository.
        owner: Authenticated active human owner.

    Returns:
        The durable close receipt, including replay of an existing request.
    """
    assert owner.user_public_id is not None
    terms = FuturesKeeperLiveCloseTerms(
        wallet_public_id=body.wallet_public_id, parent_open_public_id=body.parent_open_public_id
    )
    expires = _verify_confirmation(
        owner.user_public_id, terms, body.idempotency_key, body.confirmation_proof
    )
    tables = KeeperTables(repo, _settings_service(request))
    try:
        prior = await tables.find_live_request_by_idempotency_key(
            owner.user_public_id, body.idempotency_key
        )
        if prior is not None:
            return FuturesKeeperRequestReceiptResponse(
                request=_request_view(_match_close_replay(prior, body))
            )
        binding = await _prepare_close(tables, terms, owner.user_public_id)
        closing = NewKeeperCloseRequest(
            binding, owner.user_public_id, "live", body.parent_open_public_id, body.idempotency_key
        )
        try:
            stored = await tables.enqueue_live_close(closing, expires_at=expires, clock=_clock)
        except KeeperRequestStoreError as exc:
            raise await _active_conflict(tables, closing, exc) from exc
    except (TimeoutError, SQLAlchemyError) as exc:
        raise _unavailable(exc) from exc
    return FuturesKeeperRequestReceiptResponse(
        request=_request_view(_match_close_replay(stored, body))
    )


@router.get("/requests/by-idempotency-key", dependencies=[Depends(_no_store)])
async def recover_futures_keeper_live_receipt(
    request: Request,
    repo: _Repository,
    owner: _OwnerPrincipal,
    wallet_public_id: Annotated[UUID, Query()],
    idempotency_key: Annotated[
        str, Header(alias="Idempotency-Key", min_length=1, max_length=MAX_REQUEST_KEY_LENGTH)
    ],
) -> FuturesKeeperRequestReceiptResponse:
    """Read the exact existing live receipt without running admission or changing state.

    A missing receipt answers 404 as long as the confirmation can still be used, because the
    submission may be about to commit. After that the key is read again under the lock that
    every insert holds from its last expiry check to its commit. If no request has the key
    then, 410 with ``request_never_accepted`` says that none was accepted and none can be.

    Args:
        request: Browser request carrying the app's settings service.
        repo: Configured database repository.
        owner: Authenticated active human owner.
        wallet_public_id: Wallet the caller used for the original submission.
        idempotency_key: Exact key originally issued for the submission.

    Returns:
        Latest durable receipt for the matching request.
    """
    assert owner.user_public_id is not None
    tables = KeeperTables(repo, _settings_service(request))
    try:
        row = await tables.find_live_request_by_idempotency_key(
            owner.user_public_id, idempotency_key
        )
        if row is None and confirmation_has_ended(idempotency_key, _clock()):
            if await tables.idempotency_key_is_unused(idempotency_key):
                raise _request_never_accepted()
            row = await tables.find_live_request_by_idempotency_key(
                owner.user_public_id, idempotency_key
            )
    except (TimeoutError, SQLAlchemyError) as exc:
        raise _unavailable(exc) from exc
    if row is None or (row.wallet_public_id, row.idempotency_key) != (
        str(wallet_public_id),
        idempotency_key,
    ):
        raise _request_not_found()
    return FuturesKeeperRequestReceiptResponse(request=_request_view(row))


@router.get("/requests/{request_public_id}", dependencies=[Depends(_no_store)])
async def get_futures_keeper_live_request_status(
    request_public_id: str,
    request: Request,
    repo: _Repository,
    owner: _OwnerPrincipal,
) -> FuturesKeeperRequestReceiptResponse:
    """Return the current durable status of one live manual keeper request by UUID.

    Args:
        request_public_id: Durable manual request UUID handle.
        request: Active FastAPI request carrying ``settings_service`` on ``app.state``.
        repo: Configured database repository.
        owner: Verified active human owner browser principal.

    Returns:
        Current durable request status (``queued``, ``claimed``, ``venue_unknown``, ``open``,
        ``closing``, ``closed``, ``expired``, or ``refused``).
    """
    try:
        canonical_id = canonical_uuid(request_public_id, "request_public_id")
    except KeeperRequestValidationError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=str(exc),
        ) from exc
    settings_service = _settings_service(request)
    tables = KeeperTables(repo, settings_service)
    assert owner.user_public_id is not None
    try:
        row = await tables.get_live_request(canonical_id, actor_user_public_id=owner.user_public_id)
    except (TimeoutError, SQLAlchemyError) as exc:
        raise _unavailable(exc) from exc
    if row is None or row.mode != "live":
        raise _request_not_found()
    return FuturesKeeperRequestReceiptResponse(request=_request_view(row))
