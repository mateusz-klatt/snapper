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
from typing import cast
from uuid import UUID

from fastapi import APIRouter
from fastapi import Depends
from fastapi import HTTPException
from fastapi import Query
from fastapi import Request
from fastapi import status
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError

from snapper.api.schemas.futures_keeper import FuturesKeeperBindingView
from snapper.api.schemas.futures_keeper import FuturesKeeperContractPreview
from snapper.api.schemas.futures_keeper import FuturesKeeperLiveCloseBody
from snapper.api.schemas.futures_keeper import FuturesKeeperLiveOpenBody
from snapper.api.schemas.futures_keeper import FuturesKeeperOwnerStateResponse
from snapper.api.schemas.futures_keeper import FuturesKeeperRequestReceiptResponse
from snapper.api.schemas.futures_keeper import FuturesKeeperRequestView
from snapper.api.schemas.futures_keeper import KeeperContractName
from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.database import LiveManualRequest
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_OWNER_WEB_ENABLED
from snapper.application.futures_keeper.settings import KeeperInstructions
from snapper.application.futures_keeper.settings import is_owner_web_enabled
from snapper.application.futures_keeper.settings import is_strategy_window_active
from snapper.application.futures_keeper.settings import next_strategy_reservation_start
from snapper.application.futures_keeper.settings import read_target
from snapper.application.services.settings import SettingsService
from snapper.auth.dependencies import enforce_permission
from snapper.auth.dependencies import validate_csrf_token
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.permissions import get_effective_permissions
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.auth.tokens import TOKEN_TYPE_ACCESS
from snapper.auth.tokens import get_token_manager
from snapper.core.futures_keeper_requests import REQUEST_IDEMPOTENCY_CONFLICT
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
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.types import TradeSideEnum
from snapper.data.models import User
from snapper.data.models import where_current_revision
from snapper.data.repository import Repository
from snapper.server.dependencies import get_repository_dependency

router = APIRouter(prefix="/futures-keeper/live", tags=["futures-keeper"])

_Repository = Annotated[Repository, Depends(get_repository_dependency)]
_MAX_PRICE_AGE: Final[timedelta] = timedelta(minutes=5)
_MAX_FUTURE_SKEW: Final[timedelta] = timedelta(seconds=30)
_PREVIEW_WALLET: Final[str] = str(UUID(int=0))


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


def _current_user_can_operate_keeper(user: User | None) -> bool:
    """Check whether the current active user still has the owner keeper capability."""
    if user is None or not user.is_active:
        return False
    try:
        role = UserRole(user.role)
    except ValueError:
        return False
    return Permission.OPERATE_FUTURES_KEEPER_LIVE in get_effective_permissions(role)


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
    if not _current_user_can_operate_keeper(user_row):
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


def _contract_preview(
    instrument: KeeperContractName,
    instructions: KeeperInstructions,
    rounds: Sequence[KeeperRound],
    wallet_result: Decimal | None,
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
    loss_limit_reached = (
        target is not None
        and wallet_result is not None
        and wallet_result <= -target.plan.loss_limit_usd
    )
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
        loss_limit_reached=loss_limit_reached,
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
                    "Owner browser futures keeper mutations are disabled until the "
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
    if instructions.obstacle == "the stop is set":
        raise _conflict(LIVE_HALT_LATCHED, "Live trading halt is currently latched")
    if not instructions.allows("live"):
        raise _conflict("switch_off", "Futures keeper live switch is not enabled")
    if instructions.obstacle is not None:
        raise _conflict("live_trading_disabled", instructions.obstacle)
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
    wallet_result = _wallet_live_result(records_by_scope, binding.wallet_public_id)
    if wallet_result <= -target.plan.loss_limit_usd:
        raise _conflict("loss_limit_reached", "Futures keeper live loss limit has been reached")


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


@router.get("/state")
async def get_futures_keeper_owner_state(
    request: Request,
    repo: _Repository,
    owner: _OwnerPrincipal,
    wallet_public_id: Annotated[str | None, Query()] = None,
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
        binding = await tables.resolve_live_binding(wallet_public_id=wallet_public_id)
    except KeeperRequestStoreError as exc:
        binding_error = str(exc)
    except (TimeoutError, SQLAlchemyError) as exc:
        raise _unavailable(exc) from exc

    active_rows: tuple[LiveManualRequest, ...] = ()
    latest_row: LiveManualRequest | None = None
    if binding is not None:
        assert owner.user_public_id is not None
        try:
            active_rows = await tables.list_active_live_requests(
                binding, actor_user_public_id=owner.user_public_id
            )
            latest_row = await tables.latest_live_request_for_wallet(
                binding, actor_user_public_id=owner.user_public_id
            )
        except (TimeoutError, SQLAlchemyError) as exc:
            raise _unavailable(exc) from exc

    wallet_result = (
        None if binding is None else _wallet_live_result(records_by_scope, binding.wallet_public_id)
    )
    preview_wallet = _PREVIEW_WALLET if binding is None else binding.wallet_public_id
    previews = [
        _contract_preview(
            cast(KeeperContractName, name),
            instructions,
            read_rounds(records_by_scope.get(KeeperScope(preview_wallet, "live", name), [])),
            wallet_result,
            now,
        )
        for name in KEEPER_CONTRACTS
    ]
    return FuturesKeeperOwnerStateResponse(
        web_enabled=web_enabled,
        switch=instructions.switch,
        live_obstacle=instructions.obstacle_for("live"),
        binding=None if binding is None else _binding_view(binding),
        binding_error=binding_error,
        wallet_result_usd=None if wallet_result is None else str(wallet_result),
        contracts=previews,
        active_requests=[_request_view(row) for row in active_rows],
        latest_request=None if latest_row is None else _request_view(latest_row),
        server_time=now,
    )


@router.post(
    "/open",
    status_code=status.HTTP_202_ACCEPTED,
    dependencies=[Depends(_require_owner_browser_session), Depends(validate_csrf_token)],
)
async def submit_futures_keeper_live_open(
    body: FuturesKeeperLiveOpenBody,
    request: Request,
    repo: _Repository,
    owner: _OwnerPrincipal,
) -> FuturesKeeperRequestReceiptResponse:
    """Durably enqueue one owner-confirmed live manual futures open request.

    Args:
        body: Preview-pinned opening request body.
        request: Active FastAPI request carrying ``settings_service`` on ``app.state``.
        repo: Configured database repository.
        owner: Verified active human owner browser principal.

    Returns:
        HTTP 202 receipt containing the committed durable request handle.
    """
    settings_service = _settings_service(request)
    await _require_web_enabled(settings_service)
    now = _clock()
    cred_ts = _parse_iso_utc(body.credential_timestamp, "credential_timestamp")
    price_at = _parse_iso_utc(body.reference_price_at, "reference_price_at")
    size = _parse_decimal(body.size, "size")
    ref_price = _parse_decimal(body.reference_price, "reference_price")
    tables = KeeperTables(repo, settings_service)
    assert owner.user_public_id is not None
    try:
        prior = await tables.find_live_request_by_idempotency_key(
            owner.user_public_id, body.idempotency_key
        )
    except (TimeoutError, SQLAlchemyError) as exc:
        raise _unavailable(exc) from exc
    if prior is not None:
        return FuturesKeeperRequestReceiptResponse(
            request=_request_view(_match_open_replay(prior, body, size))
        )
    binding = await _verify_pinned_binding(
        tables,
        body.wallet_public_id,
        body.credential_public_id,
        cred_ts,
        body.identity_proof_public_id,
    )
    if price_at < now - _MAX_PRICE_AGE or price_at > now + _MAX_FUTURE_SKEW:
        raise _conflict(
            "stale_reference_price",
            "The supplied reference price timestamp is outside the permitted time window",
        )
    await _check_open_readiness(tables, binding, body.instrument, now)
    try:
        open_req = NewKeeperOpenRequest(
            binding=binding,
            requested_by_user_public_id=owner.user_public_id,
            mode="live",
            instrument=body.instrument,
            side=TradeSideEnum(body.side),
            size=size,
            reference_price=ref_price,
            reference_price_at=price_at,
            idempotency_key=body.idempotency_key,
            valid_for=timedelta(seconds=body.valid_for_seconds),
        )
        stored = await tables.enqueue_live_open(open_req, now=now)
    except KeeperRequestStoreError as exc:
        raise _conflict(exc.code, str(exc)) from exc
    except (TimeoutError, SQLAlchemyError) as exc:
        raise _unavailable(exc) from exc
    return FuturesKeeperRequestReceiptResponse(request=_request_view(stored))


@router.post(
    "/close",
    status_code=status.HTTP_202_ACCEPTED,
    dependencies=[Depends(_require_owner_browser_session), Depends(validate_csrf_token)],
)
async def submit_futures_keeper_live_close(
    body: FuturesKeeperLiveCloseBody,
    request: Request,
    repo: _Repository,
    owner: _OwnerPrincipal,
) -> FuturesKeeperRequestReceiptResponse:
    """Durably enqueue one scoped reduce-only live close against an originating manual open.

    Args:
        body: Preview-pinned scoped close body naming ``parent_open_public_id``.
        request: Active FastAPI request carrying ``settings_service`` on ``app.state``.
        repo: Configured database repository.
        owner: Verified active human owner browser principal.

    Returns:
        HTTP 202 receipt containing the committed durable close request handle.
    """
    settings_service = _settings_service(request)
    await _require_web_enabled(settings_service)
    now = _clock()
    cred_ts = _parse_iso_utc(body.credential_timestamp, "credential_timestamp")
    tables = KeeperTables(repo, settings_service)
    assert owner.user_public_id is not None
    try:
        prior = await tables.find_live_request_by_idempotency_key(
            owner.user_public_id, body.idempotency_key
        )
    except (TimeoutError, SQLAlchemyError) as exc:
        raise _unavailable(exc) from exc
    if prior is not None:
        return FuturesKeeperRequestReceiptResponse(
            request=_request_view(_match_close_replay(prior, body))
        )
    binding = await _verify_pinned_binding(
        tables,
        body.wallet_public_id,
        body.credential_public_id,
        cred_ts,
        body.identity_proof_public_id,
    )
    try:
        close_req = NewKeeperCloseRequest(
            binding=binding,
            requested_by_user_public_id=owner.user_public_id,
            mode="live",
            parent_open_public_id=body.parent_open_public_id,
            idempotency_key=body.idempotency_key,
            allow_operator_override=False,
        )
        stored = await tables.enqueue_live_close(close_req, now=now)
    except KeeperRequestStoreError as exc:
        raise _conflict(exc.code, str(exc)) from exc
    except (TimeoutError, SQLAlchemyError) as exc:
        raise _unavailable(exc) from exc
    return FuturesKeeperRequestReceiptResponse(request=_request_view(stored))


@router.get("/requests/{request_public_id}")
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
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Live futures keeper request not found",
        )
    return FuturesKeeperRequestReceiptResponse(request=_request_view(row))
