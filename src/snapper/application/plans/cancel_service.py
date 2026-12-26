"""Cancel service for plan-based cancellation.

Domain-level cancel facade used by both REST and MCP transports.
Raises specific domain exceptions instead of :class:`HTTPException`;
each caller maps those to its surface contract (REST 4xx, MCP envelope).

Idempotency: :meth:`PlansCancelService.cancel_by_plan_public_id` accepts
an optional caller-supplied ``idempotency_key`` that is persisted on the
new SCD2 row via :meth:`Repository.claim_execution_plan_cancel` — a
CAS-style claim that holds a row-level lock for the duration of the
precondition check + close-and-insert so two concurrent callers with
different keys cannot both succeed. A second call with the SAME key
returns the current plan state without re-executing the cancel; a call
with a DIFFERENT key surfaces as
:class:`PlanCancelIdempotencyKeyMismatchError` regardless of the plan's
current status (key-mismatch precedence beats terminal). The
partial-unique index ``uq_ep_active_cancel_idempotency_key`` on
``(operator_public_id, cancel_idempotency_key)`` additionally prevents
the same key from being claimed across two distinct plans
concurrently — caught as :class:`IntegrityError` and reclassified.

Source-surface attribution: the ``source_surface`` parameter (REST
threads ``"rest"``, MCP defaults to ``"mcp"``) is stamped on both the
caps submission and the inserted cancel ``TradeCommand`` so audit
downstream can attribute REST-initiated and MCP-initiated cancels
distinctly.

Sequence-stream choice: the cancel SCD2 transition + the cancel
``TradeCommand`` are stamped from the ``service.cancel`` stream
(``_CANCEL_STREAM``) regardless of caller — REST callers' response
envelopes still use their REST stream via the route's response
builder, but the venue-side audit trail is uniform across transports
because cancels are a distinct stream class (deliberate unification —
was per-transport in the legacy REST code).
"""

import datetime as dt
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from typing import cast

from loguru import logger
from sqlalchemy.exc import IntegrityError

from snapper.application.plans.params import core_order_type_from_plan_params
from snapper.application.trade.cancel_target import CancelTargetIdentityReader
from snapper.application.trade.cancel_target import cancel_target_exchange_order_id
from snapper.application.trade.cancel_target import target_end_time
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.submission import TradeCommandSubmission
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.permissions import has_effective_permission
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.core.json_types import JsonObject
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.types import TERMINAL_EXECUTION_PLAN_STATUSES
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.live_halt_store import LiveHaltCancelBlockedError
from snapper.data.protective_plan_recovery import PROTECTIVE_PLAN_TYPES
from snapper.data.repository import ExecutionPlanCancelClaim
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import CancelClaimResult
from snapper.data.repository_types import ExecutionPlanRow
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.data.repository_types import protective_plan_cancel_child
from snapper.data.unique_violations import is_unique_violation_of
from snapper.messaging.infrastructure.publisher import SequenceTracker

_TERMINAL_STATUSES: frozenset[str] = TERMINAL_EXECUTION_PLAN_STATUSES
_CANCEL_REQUESTED_STATUS = "cancel_requested"
_CANCEL_STREAM = "service.cancel"
_CANCEL_IDEMPOTENCY_KEY_INDEX = "uq_ep_active_cancel_idempotency_key"
_SQLITE_CANCEL_IDEMPOTENCY_MESSAGE = (
    "UNIQUE constraint failed: execution_plans.operator_public_id, "
    "execution_plans.cancel_idempotency_key"
)


def _is_cancel_idempotency_key_unique_violation(exc: IntegrityError) -> bool:
    """Return ``True`` when ``exc`` is a unique-violation on the cancel key index.

    Delegates to :func:`snapper.data.unique_violations.is_unique_violation_of`:

    - PostgreSQL: SQLSTATE ``23505`` and the constraint
      ``uq_ep_active_cancel_idempotency_key``, read through SQLAlchemy
      2.1's asyncpg adapter (``orig.orig.constraint_name``), with an
      exact quoted-identifier fallback on the primary message line.
    - SQLite: code ``2067`` and exactly the message SQLite produces for
      the ``(operator_public_id, cancel_idempotency_key)`` index.

    Errs on the conservative side: returns ``False`` for any other
    IntegrityError so the caller falls through to
    :class:`PlanConcurrentChangeError` (retryable) rather than
    declaring a permanent ``idempotency_key_conflict``.
    """
    return is_unique_violation_of(
        exc,
        index_name=_CANCEL_IDEMPOTENCY_KEY_INDEX,
        sqlite_message=_SQLITE_CANCEL_IDEMPOTENCY_MESSAGE,
    )


class PlanCancelError(Exception):
    """Base class for cancel-service domain errors."""


class PlanNotFoundError(PlanCancelError):
    """Plan with the supplied public_id does not exist at as_of=now."""

    def __init__(self, plan_public_id: str) -> None:
        """Build the error with the missing plan's public_id."""
        super().__init__(f"Execution plan not found: {plan_public_id!r}")
        self.plan_public_id = plan_public_id


class PlanScopeError(PlanCancelError):
    """Caller does not have wallet scope for the plan.

    REST callers map this to HTTP 403; MCP callers collapse it to the
    entity-specific not-found code (``order_not_found``) per the project
    anti-enumeration rule so callers cannot distinguish "wallet not
    yours" from "wallet does not exist."
    """

    def __init__(self, plan_public_id: str) -> None:
        """Build the error with the out-of-scope plan's public_id."""
        super().__init__(f"Caller is not in scope for plan {plan_public_id!r}")
        self.plan_public_id = plan_public_id


class PlanAlreadyTerminalError(PlanCancelError):
    """Plan is in a terminal status (``completed`` / ``cancelled`` / ``failed`` / ``expired``)."""

    def __init__(self, plan_public_id: str, status: str) -> None:
        """Build the error with the terminal plan's public_id and current status."""
        super().__init__(f"Plan {plan_public_id!r} is already in terminal status {status!r}")
        self.plan_public_id = plan_public_id
        self.status = status


class PlanCancelInProgressError(PlanCancelError):
    """Plan is already in ``cancel_requested`` status with no matching idempotency key.

    Raised when the caller did not supply an ``idempotency_key`` that
    matches the one persisted on the active row. Distinct from
    :class:`PlanCancelIdempotencyKeyMismatchError` so the surface can
    decide whether to expose the difference.
    """

    def __init__(self, plan_public_id: str) -> None:
        """Build the error for a plan whose cancel is already in flight."""
        super().__init__(f"Plan {plan_public_id!r} cancel already in progress")
        self.plan_public_id = plan_public_id


class PlanCancelIdempotencyKeyMismatchError(PlanCancelError):
    """Plan has a ``cancel_idempotency_key`` different from the supplied one."""

    def __init__(self, plan_public_id: str) -> None:
        """Build the error for a key-conflict on the cancel transition."""
        super().__init__(
            f"Plan {plan_public_id!r} cancel_idempotency_key does not match supplied key"
        )
        self.plan_public_id = plan_public_id


class PlanConcurrentChangeError(PlanCancelError):
    """SCD2 update lost the race against a concurrent status transition."""

    def __init__(self, plan_public_id: str) -> None:
        """Build the error for a CAS race on the SCD2 transition."""
        super().__init__(f"Plan {plan_public_id!r} status changed concurrently")
        self.plan_public_id = plan_public_id


class PlanCancelEmitError(PlanCancelError):
    """Cancel TradeCommand could not be persisted."""

    def __init__(self, plan_public_id: str, cause: BaseException) -> None:
        """Build the error wrapping the underlying insert failure cause."""
        super().__init__(f"Failed to emit cancel command for plan {plan_public_id!r}: {cause}")
        self.plan_public_id = plan_public_id
        self.__cause__ = cause


class PlanPostCancelReloadError(PlanCancelEmitError):
    """Plan disappeared between the cancel transition and the post-cancel reload.

    Inherits from :class:`PlanCancelEmitError` so existing callers
    (e.g. MCP) that catch the parent continue to handle this race
    without code change. REST distinguishes it to preserve the legacy
    ``"Plan updated but not found"`` 500 detail string.
    """

    def __init__(self, plan_public_id: str) -> None:
        """Build the error for the rare reload-after-transition disappearance."""
        super().__init__(
            plan_public_id,
            RuntimeError("Plan disappeared after cancel transition"),
        )
        self.plan_public_id = plan_public_id


def _json_str_param(params: JsonObject, key: str) -> str | None:
    """Return a string JSON param or ``None`` when absent or not a string."""
    value = params.get(key)
    if isinstance(value, str):
        return value
    return None


def _build_cancel_submission(
    plan: ExecutionPlanRow,
    principal: AuthPrincipal,
    *,
    source_surface: str,
    enforce_live_cancel_caps: bool = False,
) -> TradeCommandSubmission:
    """Build the caps-enforcer submission for the cancel action.

    Args:
        plan: SCD2-active plan row being cancelled.
        principal: Authenticated caller used for caps attribution.
        source_surface: Origin transport (``"mcp"`` or ``"rest"``)
            stamped on the submission so caps audit can attribute the
            attempt distinctly.
        enforce_live_cancel_caps: When True, enforce live submit caps and
            halt-latch clearance at admission (used for MCP OAuth cancels).
    """
    order_type = core_order_type_from_plan_params(plan["params"])
    return TradeCommandSubmission(
        user_public_id=principal.user_public_id,
        operator_public_id=plan["operator_public_id"],
        wallet_public_id=plan["wallet_public_id"],
        instrument_public_id=plan["instrument_public_id"],
        command_type="cancel",
        side=plan["side"],
        order_type=order_type,
        quantity=None,
        price=None,
        source_surface=source_surface,
        idempotency_key=None,
        execution_exchange=plan["exchange"],
        enforce_live_cancel_caps=(
            enforce_live_cancel_caps and plan["mode"] == ExecutionModeEnum.LIVE
        ),
    )


def _build_cancel_trade_command(
    *,
    plan: ExecutionPlanRow,
    principal: AuthPrincipal,
    child_client_order_id: str,
    native_instrument: str,
    exchange_order_id: str | None,
    bus_time: datetime,
    now: datetime,
    session_id: str,
    sequence_id: int,
    source_surface: str,
) -> TradeCommandInsertRow:
    """Build the venue-facing cancel TradeCommand for a child order.

    Args:
        plan: Plan being cancelled.
        principal: Authenticated caller used for ``user_public_id``
            attribution.
        child_client_order_id: Child order's client ID.
        native_instrument: Venue-native instrument identifier.
        exchange_order_id: Venue-assigned exchange order ID, or
            ``None`` when the venue has not yet ACK'd the original
            order.
        bus_time: Bus-time UTC timestamp for the SCD2 row.
        now: Wall-clock UTC for ``created_at``.
        session_id: Provenance session for the cancel command.
        sequence_id: Provenance sequence for the cancel command.
        source_surface: Origin transport (``"mcp"`` or ``"rest"``)
            stamped on the command so audit can attribute the cancel
            distinctly. MCP and REST callers thread their own value
            through; the service does not assume a default.
    """
    params = plan["params"]
    return TradeCommandInsertRow(
        command_type="cancel",
        shard_key=plan["shard_key"],
        exchange=plan["exchange"],
        instrument=native_instrument,
        mode=plan["mode"],
        strategy_id="manual",
        client_order_id=child_client_order_id,
        venue_client_id=child_client_order_id,
        side=plan["side"],
        order_type=core_order_type_from_plan_params(params),
        quantity=plan["total_quantity"],
        price=cast(float | None, params.get("price")),
        leverage=cast(int | None, params.get("leverage")),
        reduce_only=False,
        status=TradeCommandStatusEnum.CREATED,
        created_at=now,
        correlation_id=plan["public_id"],
        session_id=session_id,
        sequence_id=sequence_id,
        timestamp=bus_time,
        wallet_public_id=plan["wallet_public_id"],
        operator_public_id=plan["operator_public_id"],
        user_public_id=principal.user_public_id or principal.username,
        plan_public_id=plan["public_id"],
        exchange_order_id=exchange_order_id,
        source_surface=source_surface,
    )


@dataclass(frozen=True, slots=True)
class OAuthPlanCancelRequest:
    """Inputs for one MCP OAuth plan cancel with instrument scope and live halt/caps guards."""

    plan_public_id: str
    idempotency_key: str | None
    principal: AuthPrincipal
    repo: Repository
    tracker: SequenceTracker
    caps_enforcer: TradingCapsEnforcer


@dataclass(frozen=True, slots=True)
class _CancelRequest:
    """Request and provenance for cancelling a plan or re-emitting a stranded cancel."""

    plan: ExecutionPlanRow
    idempotency_key: str | None
    principal: AuthPrincipal
    repo: Repository
    tracker: SequenceTracker
    caps_enforcer: TradingCapsEnforcer
    now: datetime
    source_surface: str
    enforce_live_cancel_caps: bool = False


def _is_live_kraken_protective_plan(plan: ExecutionPlanRow) -> bool:
    """Return True when ``plan`` is a live Kraken protective stop or bracket."""
    return (
        plan["plan_type"] in PROTECTIVE_PLAN_TYPES
        and plan["exchange"] == ExchangeEnum.KRAKEN
        and plan["mode"] == ExecutionModeEnum.LIVE
    )


def _cancel_target(plan: ExecutionPlanRow) -> tuple[str, str] | None:
    """Return ``(child_client_order_id, native_instrument)`` when cancellable, else None."""
    params = plan["params"]
    child_id = (
        protective_plan_cancel_child(params)
        if _is_live_kraken_protective_plan(plan)
        else _json_str_param(params, "child_client_order_id")
    )
    native_instrument = _json_str_param(params, "native_instrument")
    if child_id is None or native_instrument is None:
        return None
    return child_id, native_instrument


async def _stranded_cancel_target_ended(
    repo: Repository,
    plan: ExecutionPlanRow,
    child_client_order_id: str,
) -> bool:
    """Return whether a stranded cancel must not be re-emitted for this child.

    Matches :meth:`PlanExecutorService._stranded_cancel_target_ended`: a child
    whose create/submit command already ended ``cancelled``, ``filled``, or
    ``expired`` with venue evidence gets no new cancel command. A raising
    lookup is logged and preserves the venue-cancel path.

    Args:
        repo: Repository supplying child create-command and venue evidence.
        plan: Plan row currently in ``cancel_requested``.
        child_client_order_id: Child order the cancel would target.

    Returns:
        True when the child has durable venue evidence of having ended.
    """
    if not isinstance(repo, SQLAlchemyRepository):
        return False
    try:
        target = await repo.get_active_create_command_by_client_order_id(
            child_client_order_id, plan["exchange"]
        )
        ended_at = (
            None
            if target is None
            else await target_end_time(repo, target["status"], child_client_order_id)
        )
    except Exception as exc:
        logger.error(
            "Stranded cancel target lookup failed for plan {} child {}: {}",
            plan["public_id"],
            child_client_order_id,
            exc,
        )
        return False
    if ended_at is None:
        return False
    assert target is not None
    logger.info(
        "PlansCancelService: stranded cancel not re-emitted for plan {}: child {} "
        "already ended {}",
        plan["public_id"],
        child_client_order_id,
        target["status"],
    )
    return True


async def _persist_cancel_command(
    repo: Repository,
    plan: ExecutionPlanRow,
    command: TradeCommandInsertRow,
    *,
    require_live_halt_clear: bool = False,
) -> tuple[bool, ExecutionPlanRow | None]:
    """Atomically persist ``command`` under the plan row lock when absent."""
    if isinstance(repo, SQLAlchemyRepository):
        return await repo.insert_plan_cancel_command_if_absent(
            plan_public_id=plan["public_id"],
            row=command,
            require_live_halt_clear=require_live_halt_clear,
        )
    await repo.insert_trade_command(command, ownership=None)
    return (True, plan)


async def _enforce_scope(
    *,
    repo: Repository,
    principal: AuthPrincipal,
    plan: ExecutionPlanRow,
    enforce_instrument_scope: bool = False,
) -> None:
    """Raise :class:`PlanScopeError` when the caller cannot reach the plan's target."""
    if has_effective_permission(
        principal.role,
        principal.permissions,
        principal.permission_scope_version,
        Permission.IMPERSONATE_OPERATOR,
    ):
        return
    accessible = await repo.list_accessible_wallets_for_operators(
        list(principal.operator_public_ids), as_of=None
    )
    if plan["wallet_public_id"] not in {row["public_id"] for row in accessible}:
        raise PlanScopeError(plan["public_id"])
    if not enforce_instrument_scope:
        return
    for operator_public_id in principal.operator_public_ids:
        covered = await repo.list_grant_covered_instrument_public_ids(
            operator_public_id, plan["wallet_public_id"], as_of=None
        )
        if plan["instrument_public_id"] in covered:
            return
    raise PlanScopeError(plan["public_id"])


def _check_idempotency_replay(
    *,
    plan: ExecutionPlanRow,
    idempotency_key: str | None,
) -> bool:
    """Return ``True`` when the supplied key marks an idempotent replay.

    A replay match short-circuits the cancel: the caller receives the
    current plan state without re-executing the cancel transition and
    without raising ``PlanAlreadyTerminalError`` on terminal plans.
    """
    if idempotency_key is None:
        return False
    existing = plan.get("cancel_idempotency_key")
    return existing is not None and existing == idempotency_key


def _enforce_idempotency_key_consistency(
    *,
    plan: ExecutionPlanRow,
    idempotency_key: str | None,
) -> None:
    """Raise :class:`PlanCancelIdempotencyKeyMismatchError` on conflicting keys.

    Called BEFORE terminal/cancel-in-progress checks so the caller gets
    the most informative error code: a different supplied key on a
    plan that already claimed one is a contract violation regardless of
    the plan's current status.
    """
    if idempotency_key is None:
        return
    existing = plan.get("cancel_idempotency_key")
    if existing is not None and existing != idempotency_key:
        raise PlanCancelIdempotencyKeyMismatchError(plan["public_id"])


class PlansCancelService:
    """Domain-level cancel facade for plan-based cancellation."""

    @staticmethod
    async def cancel_oauth_plan(request: OAuthPlanCancelRequest) -> ExecutionPlanRow:
        """Cancel a plan for an MCP OAuth delegate with instrument scope and live guards.

        Args:
            request: Target plan, idempotency key, caller principal, and dependencies.

        Returns:
            Updated :class:`ExecutionPlanRow` after the cancel claim or replay.
        """
        return await PlansCancelService._cancel_plan(
            OAuthPlanCancelRequest(
                plan_public_id=request.plan_public_id,
                idempotency_key=request.idempotency_key,
                principal=request.principal,
                repo=request.repo,
                tracker=request.tracker,
                caps_enforcer=request.caps_enforcer,
            ),
            source_surface="mcp",
            enforce_oauth_guards=True,
        )

    @staticmethod
    async def cancel_by_plan_public_id(
        *,
        plan_public_id: str,
        idempotency_key: str | None,
        principal: AuthPrincipal,
        repo: Repository,
        tracker: SequenceTracker,
        caps_enforcer: TradingCapsEnforcer,
        source_surface: str = "mcp",
    ) -> ExecutionPlanRow:
        """Cancel a plan and return the updated row.

        Args:
            plan_public_id: UUID7 of the execution plan to cancel.
            idempotency_key: Caller-supplied dedup key. ``None`` skips
                the idempotency claim entirely (legacy REST path);
                non-``None`` is persisted on the new SCD2 row, and
                replays the current state on subsequent same-key calls.
            principal: Authenticated caller used for wallet-scope check
                and cancel-command provenance.
            repo: Repository dependency.
            tracker: Per-component :class:`SequenceTracker` for the
                cancel-command + status-transition session/sequence
                stamping.
            caps_enforcer: Per-user :class:`TradingCapsEnforcer` that
                gates the cancel-command insert against user caps.
            source_surface: Origin transport stamped on the cancel
                ``TradeCommand`` + caps submission. Defaults to
                ``"mcp"`` for the historical caller; the REST route
                threads ``"rest"`` so audit attribution stays
                surface-distinct.

        Returns:
            Updated :class:`ExecutionPlanRow` after the SCD2 cancel
            transition. On idempotent replay, the current row is
            returned unchanged unless the plan is in
            ``cancel_requested`` with no pending cancel command (for
            example after an earlier insert failure or after an earlier
            cancel command already ended), in which case a new cancel
            command is emitted before returning the latest plan row. A
            repeated keyless/post-keyless cancel on such a plan also
            emits the missing cancel command and returns the plan
            instead of raising :class:`PlanCancelInProgressError`.

        Raises:
            PlanNotFoundError: plan not present.
            PlanScopeError: caller out of wallet scope.
            PlanAlreadyTerminalError: plan terminal AND no idempotent replay.
            PlanCancelInProgressError: plan in ``cancel_requested`` AND no
                replay AND a cancel command is already pending (or the plan
                has no cancellable child target).
            PlanCancelIdempotencyKeyMismatchError: conflicting key.
            PlanConcurrentChangeError: SCD2 race.
            CapsViolationError: caps rejected the emit.
            PlanCancelEmitError: child cancel command insert failed.
        """
        return await PlansCancelService._cancel_plan(
            OAuthPlanCancelRequest(
                plan_public_id=plan_public_id,
                idempotency_key=idempotency_key,
                principal=principal,
                repo=repo,
                tracker=tracker,
                caps_enforcer=caps_enforcer,
            ),
            source_surface=source_surface,
            enforce_oauth_guards=False,
        )

    @staticmethod
    async def _cancel_plan(
        entry: OAuthPlanCancelRequest,
        *,
        source_surface: str,
        enforce_oauth_guards: bool,
    ) -> ExecutionPlanRow:
        """Shared implementation for REST/PAT cancels and guarded MCP OAuth cancels."""
        plan_public_id = entry.plan_public_id
        idempotency_key = entry.idempotency_key
        principal = entry.principal
        repo = entry.repo
        tracker = entry.tracker
        caps_enforcer = entry.caps_enforcer
        enforce_instrument_scope = enforce_oauth_guards
        enforce_live_cancel_caps = enforce_oauth_guards
        now = datetime.now(UTC)
        plan = await repo.get_execution_plan(plan_public_id, as_of=now)
        if plan is None:
            raise PlanNotFoundError(plan_public_id)
        await _enforce_scope(
            repo=repo,
            principal=principal,
            plan=plan,
            enforce_instrument_scope=enforce_instrument_scope,
        )
        request = _CancelRequest(
            plan=plan,
            idempotency_key=idempotency_key,
            principal=principal,
            repo=repo,
            tracker=tracker,
            caps_enforcer=caps_enforcer,
            now=now,
            source_surface=source_surface,
            enforce_live_cancel_caps=enforce_live_cancel_caps,
        )
        try:
            if _check_idempotency_replay(plan=plan, idempotency_key=idempotency_key):
                repaired = await PlansCancelService._reemit_missing_cancel_if_stranded(
                    request, is_replay=True
                )
                return repaired if repaired is not None else plan
            _enforce_idempotency_key_consistency(plan=plan, idempotency_key=idempotency_key)
            if plan["status"] in _TERMINAL_STATUSES:
                raise PlanAlreadyTerminalError(plan["public_id"], plan["status"])
            if plan["status"] == _CANCEL_REQUESTED_STATUS:
                repaired = await PlansCancelService._reemit_missing_cancel_if_stranded(
                    request, is_replay=False
                )
                if repaired is not None:
                    return repaired
                raise PlanCancelInProgressError(plan["public_id"])
            return await PlansCancelService._execute_cancel(request)
        except LiveHaltCancelBlockedError as exc:
            raise CapsViolationError(LIVE_HALT_LATCHED) from exc

    @staticmethod
    async def _reemit_missing_cancel_if_stranded(
        request: _CancelRequest,
        *,
        is_replay: bool,
    ) -> ExecutionPlanRow | None:
        """Emit a missing cancel command for a ``cancel_requested`` plan on retry.

        When an earlier cancel claim moved a plan to ``cancel_requested`` and
        no pending cancel ``TradeCommand`` exists (after an insert failure, or
        after an earlier cancel command already ended), re-reads the plan and
        ``has_pending_cancel_command`` with a fresh timestamp inside
        ``caps_enforcer.guard`` so two concurrent retries cannot insert
        duplicate cancel commands.

        Args:
            request: Plan, caller, repository, tracker, caps enforcer, and time.
            is_replay: Whether the caller matched the plan's cancel idempotency key.

        Returns:
            The latest plan row when a cancel command was emitted (or on a
            replay whose plan left ``cancel_requested`` while waiting), or
            ``None`` when a cancel command is already pending or no target exists.
        """
        plan = request.plan
        if plan["status"] != _CANCEL_REQUESTED_STATUS:
            return None
        target = _cancel_target(plan)
        if target is None:
            return None
        if await request.repo.has_pending_cancel_command(target[0], as_of=request.now):
            return None
        if await _stranded_cancel_target_ended(request.repo, plan, target[0]):
            return None
        submission = _build_cancel_submission(
            plan,
            request.principal,
            source_surface=request.source_surface,
            enforce_live_cancel_caps=request.enforce_live_cancel_caps,
        )
        async with request.caps_enforcer.guard(submission):
            return await PlansCancelService._emit_stranded_under_guard(request, is_replay=is_replay)

    @staticmethod
    async def _emit_stranded_under_guard(
        request: _CancelRequest,
        *,
        is_replay: bool,
    ) -> ExecutionPlanRow | None:
        """Re-check plan state, child finality, and pending cancel under the plan lock."""
        recheck_at = datetime.now(UTC)
        latest = await request.repo.get_execution_plan(request.plan["public_id"], as_of=recheck_at)
        if latest is None or latest["status"] != _CANCEL_REQUESTED_STATUS:
            return PlansCancelService._resolve_post_guard_plan_change(
                request.plan, latest, is_replay=is_replay
            )
        target = _cancel_target(latest)
        if target is None or await request.repo.has_pending_cancel_command(
            target[0], as_of=recheck_at
        ):
            return None
        child_id, native_instrument = target
        if await _stranded_cancel_target_ended(request.repo, latest, child_id):
            return None
        refreshed = _CancelRequest(
            plan=latest,
            idempotency_key=request.idempotency_key,
            principal=request.principal,
            repo=request.repo,
            tracker=request.tracker,
            caps_enforcer=request.caps_enforcer,
            now=recheck_at,
            source_surface=request.source_surface,
            enforce_live_cancel_caps=request.enforce_live_cancel_caps,
        )
        if _is_live_kraken_protective_plan(latest):
            inserted, locked_plan = await PlansCancelService._emit_protective_cancel(
                refreshed, latest
            )
        else:
            inserted, locked_plan = await PlansCancelService._emit_standard_cancel(
                refreshed, latest, child_id, native_instrument
            )
        return PlansCancelService._resolve_stranded_emit_outcome(
            request.plan,
            latest,
            inserted=inserted,
            locked_plan=locked_plan,
            is_replay=is_replay,
        )

    @staticmethod
    def _resolve_stranded_emit_outcome(
        initial_plan: ExecutionPlanRow,
        latest: ExecutionPlanRow,
        *,
        inserted: bool,
        locked_plan: ExecutionPlanRow | None,
        is_replay: bool,
    ) -> ExecutionPlanRow | None:
        """Translate an atomic plan-locked cancel insert result for stranded retries."""
        if inserted:
            return locked_plan if locked_plan is not None else latest
        if locked_plan is None or locked_plan["status"] != _CANCEL_REQUESTED_STATUS:
            return PlansCancelService._resolve_post_guard_plan_change(
                initial_plan, locked_plan, is_replay=is_replay
            )
        return None

    @staticmethod
    def _resolve_post_guard_plan_change(
        plan: ExecutionPlanRow,
        latest: ExecutionPlanRow | None,
        *,
        is_replay: bool,
    ) -> ExecutionPlanRow:
        """Resolve a plan whose status changed while a stranded retry waited for the guard."""
        if is_replay:
            return latest if latest is not None else plan
        if latest is not None and latest["status"] in _TERMINAL_STATUSES:
            raise PlanAlreadyTerminalError(latest["public_id"], latest["status"])
        raise PlanConcurrentChangeError(plan["public_id"])

    @staticmethod
    async def _emit_standard_cancel(
        request: _CancelRequest,
        plan: ExecutionPlanRow,
        child_client_order_id: str,
        native_instrument: str,
    ) -> tuple[bool, ExecutionPlanRow | None]:
        """Persist the cancel TradeCommand for a stranded non-protective plan."""
        bus_time = max(dt.datetime.now(dt.UTC), plan["timestamp"])
        try:
            exchange_order_id = await request.repo.get_exchange_order_id_for_client_order_id(
                child_client_order_id, as_of=request.now
            )
            cancel_cmd = _build_cancel_trade_command(
                plan=plan,
                principal=request.principal,
                child_client_order_id=child_client_order_id,
                native_instrument=native_instrument,
                exchange_order_id=exchange_order_id,
                bus_time=bus_time,
                now=request.now,
                session_id=request.tracker.session_id,
                sequence_id=request.tracker.next_sequence(_CANCEL_STREAM),
                source_surface=request.source_surface,
            )
            return await _persist_cancel_command(
                request.repo,
                plan,
                cancel_cmd,
                require_live_halt_clear=request.enforce_live_cancel_caps,
            )
        except LiveHaltCancelBlockedError:
            raise
        except Exception as exc:
            raise PlanCancelEmitError(plan["public_id"], exc) from exc

    @staticmethod
    async def _execute_cancel(request: _CancelRequest) -> ExecutionPlanRow:
        """Run the SCD2 transition + (conditional) cancel command emit."""
        plan = request.plan
        idempotency_key = request.idempotency_key
        principal = request.principal
        repo = request.repo
        tracker = request.tracker
        caps_enforcer = request.caps_enforcer
        now = request.now
        source_surface = request.source_surface
        enforce_live_cancel_caps = request.enforce_live_cancel_caps
        if _is_live_kraken_protective_plan(plan):
            return await PlansCancelService._execute_protective_cancel(request)
        params = plan["params"]
        child_client_order_id = _json_str_param(params, "child_client_order_id")
        native_instrument = _json_str_param(params, "native_instrument")
        bus_time = dt.datetime.now(dt.UTC)
        session_id = tracker.session_id
        plan_public_id = plan["public_id"]
        if child_client_order_id is not None and native_instrument is not None:
            exchange_order_id = await repo.get_exchange_order_id_for_client_order_id(
                child_client_order_id, as_of=now
            )
            try:
                submission = _build_cancel_submission(
                    plan,
                    principal,
                    source_surface=source_surface,
                    enforce_live_cancel_caps=enforce_live_cancel_caps,
                )
                async with caps_enforcer.guard(submission):
                    claim = await PlansCancelService._claim_cancel_transition_for_request(
                        request, bus_time
                    )
                    if claim["outcome"] == "replay":
                        assert claim["plan"] is not None
                        return claim["plan"]
                    cancel_cmd = _build_cancel_trade_command(
                        plan=plan,
                        principal=principal,
                        child_client_order_id=child_client_order_id,
                        native_instrument=native_instrument,
                        exchange_order_id=exchange_order_id,
                        bus_time=bus_time,
                        now=now,
                        session_id=session_id,
                        sequence_id=tracker.next_sequence(_CANCEL_STREAM),
                        source_surface=source_surface,
                    )
                    try:
                        await _persist_cancel_command(
                            repo,
                            plan,
                            cancel_cmd,
                            require_live_halt_clear=enforce_live_cancel_caps,
                        )
                    except LiveHaltCancelBlockedError:
                        raise
                    except Exception as exc:
                        await PlansCancelService._compensate_failed_cancel(
                            repo=repo,
                            plan_public_id=plan_public_id,
                            bus_time=bus_time,
                            session_id=session_id,
                            tracker=tracker,
                            exc=exc,
                        )
                        raise PlanCancelEmitError(plan_public_id, exc) from exc
            except CapsViolationError:
                replay_on_caps = await PlansCancelService._reclassify_post_caps_rejection(
                    repo=repo,
                    plan_public_id=plan_public_id,
                    idempotency_key=idempotency_key,
                )
                if replay_on_caps is not None:
                    return replay_on_caps
                raise
        else:
            claimed = await PlansCancelService._claim_cancel_without_child(request, bus_time)
            if claimed is not None:
                return claimed
        updated = await repo.get_execution_plan(plan_public_id, as_of=bus_time)
        if updated is None:
            raise PlanPostCancelReloadError(plan_public_id)
        return updated

    @staticmethod
    async def _claim_cancel_without_child(
        request: _CancelRequest, bus_time: datetime
    ) -> ExecutionPlanRow | None:
        """Claim a cancel for a plan without a child order, guarding OAuth live plans."""
        plan_public_id = request.plan["public_id"]

        async def _claim() -> ExecutionPlanRow | None:
            claim = await PlansCancelService._claim_cancel_transition_for_request(request, bus_time)
            if claim["outcome"] == "replay":
                assert claim["plan"] is not None
                return claim["plan"]
            return None

        if not (
            request.enforce_live_cancel_caps and request.plan["mode"] == ExecutionModeEnum.LIVE
        ):
            return await _claim()
        try:
            submission = _build_cancel_submission(
                request.plan,
                request.principal,
                source_surface=request.source_surface,
                enforce_live_cancel_caps=True,
            )
            async with request.caps_enforcer.guard(submission):
                return await _claim()
        except CapsViolationError:
            replay = await PlansCancelService._reclassify_post_caps_rejection(
                repo=request.repo,
                plan_public_id=plan_public_id,
                idempotency_key=request.idempotency_key,
            )
            if replay is not None:
                return replay
            raise

    @staticmethod
    async def _execute_protective_cancel(request: _CancelRequest) -> ExecutionPlanRow:
        """Claim and cancel the child carried by the winning protective plan revision."""
        plan_id = request.plan["public_id"]
        submission = _build_cancel_submission(
            request.plan,
            request.principal,
            source_surface=request.source_surface,
            enforce_live_cancel_caps=request.enforce_live_cancel_caps,
        )
        try:
            async with request.caps_enforcer.guard(submission):
                claim = await PlansCancelService._claim_cancel_transition_for_request(
                    request, dt.datetime.now(dt.UTC)
                )
                claimed_plan = claim["plan"]
                assert claimed_plan is not None
                if claim["outcome"] == "claimed" and not claim.get("protective_child_unsent"):
                    await PlansCancelService._emit_protective_cancel(request, claimed_plan)
                return claimed_plan
        except CapsViolationError:
            replay = await PlansCancelService._reclassify_post_caps_rejection(
                repo=request.repo, plan_public_id=plan_id, idempotency_key=request.idempotency_key
            )
            if replay is not None:
                return replay
            raise

    @staticmethod
    async def _emit_protective_cancel(
        request: _CancelRequest, plan: ExecutionPlanRow
    ) -> tuple[bool, ExecutionPlanRow | None]:
        """Stage a cancel that waits for Kraken identity when the send is in flight."""
        child_id = protective_plan_cancel_child(plan["params"])
        native_instrument = _json_str_param(plan["params"], "native_instrument")
        if child_id is None or native_instrument is None:
            return (False, plan)
        bus_time = max(dt.datetime.now(dt.UTC), plan["timestamp"])
        try:
            exchange_order_id = await cancel_target_exchange_order_id(
                cast(CancelTargetIdentityReader, request.repo), child_id, plan["exchange"], bus_time
            )
            command = _build_cancel_trade_command(
                plan=plan,
                principal=request.principal,
                child_client_order_id=child_id,
                native_instrument=native_instrument,
                exchange_order_id=exchange_order_id,
                bus_time=bus_time,
                now=request.now,
                session_id=request.tracker.session_id,
                sequence_id=request.tracker.next_sequence(_CANCEL_STREAM),
                source_surface=request.source_surface,
            )
            if not exchange_order_id:
                command["status"] = TradeCommandStatusEnum.AWAITING_TARGET
            return await _persist_cancel_command(
                request.repo,
                plan,
                command,
                require_live_halt_clear=request.enforce_live_cancel_caps,
            )
        except LiveHaltCancelBlockedError:
            raise
        except Exception as exc:
            raise PlanCancelEmitError(plan["public_id"], exc) from exc

    @staticmethod
    async def _claim_cancel_transition_for_request(
        request: _CancelRequest, bus_time: datetime
    ) -> CancelClaimResult:
        """Claim a cancel transition, fencing against the live halt latch for OAuth.

        Delegates to :meth:`SQLAlchemyRepository.claim_execution_plan_cancel_fenced`
        for OAuth live plans and :meth:`Repository.claim_execution_plan_cancel`
        otherwise, holding a row-level lock for the duration of the precondition
        check and SCD2 close-and-insert.

        Returns the winning claim or idempotent replay with the exact plan row.

        Maps CAS outcomes and cross-plan unique-index races via
        :meth:`_reclassify_race_loser` and :meth:`_dispatch_cancel_claim`.
        """
        repo = request.repo
        plan_public_id = request.plan["public_id"]
        sequence_id = request.tracker.next_sequence(_CANCEL_STREAM)
        try:
            if (
                request.enforce_live_cancel_caps
                and isinstance(repo, SQLAlchemyRepository)
                and request.plan["mode"] == ExecutionModeEnum.LIVE
            ):
                result = await repo.claim_execution_plan_cancel_fenced(
                    ExecutionPlanCancelClaim(
                        public_id=plan_public_id,
                        idempotency_key=request.idempotency_key,
                        bus_time=bus_time,
                        session_id=request.tracker.session_id,
                        sequence_id=sequence_id,
                        cancel_requested_at=request.now,
                        require_live_halt_clear=True,
                    )
                )
            else:
                result = await repo.claim_execution_plan_cancel(
                    public_id=plan_public_id,
                    idempotency_key=request.idempotency_key,
                    bus_time=bus_time,
                    session_id=request.tracker.session_id,
                    sequence_id=sequence_id,
                    cancel_requested_at=request.now,
                )
        except IntegrityError as exc:
            replay = await PlansCancelService._reclassify_race_loser(
                repo=repo,
                plan_public_id=plan_public_id,
                idempotency_key=request.idempotency_key,
                cause=exc,
            )
            if replay is not None:
                return CancelClaimResult(outcome="replay", plan=replay)
            raise PlanConcurrentChangeError(plan_public_id) from exc
        return PlansCancelService._dispatch_cancel_claim(
            plan_public_id=plan_public_id, result=result
        )

    @staticmethod
    def _dispatch_cancel_claim(
        *, plan_public_id: str, result: CancelClaimResult
    ) -> CancelClaimResult:
        """Map a :class:`CancelClaimResult` to the service's contract."""
        outcome = result["outcome"]
        plan = result["plan"]
        if outcome in ("claimed", "replay"):
            assert plan is not None
            return result
        if outcome == "key_mismatch":
            raise PlanCancelIdempotencyKeyMismatchError(plan_public_id)
        if outcome == "terminal":
            assert plan is not None
            raise PlanAlreadyTerminalError(plan_public_id, plan["status"])
        if outcome == "in_progress":
            raise PlanCancelInProgressError(plan_public_id)
        raise PlanConcurrentChangeError(plan_public_id)

    @staticmethod
    async def _reclassify_race_loser(
        *,
        repo: Repository,
        plan_public_id: str,
        idempotency_key: str | None,
        cause: IntegrityError,
    ) -> ExecutionPlanRow | None:
        """Reload the plan post-race and decide the loser's outcome.

        Returns the post-race :class:`ExecutionPlanRow` when the
        caller's outcome is an idempotent replay (same key persisted on
        either an active ``cancel_requested`` or a terminal row).
        Returns ``None`` and lets the outer call raise
        :class:`PlanConcurrentChangeError` when no specific contract
        applies. Raises a precise domain error otherwise.

        Cross-plan key reuse (post-reload plan still has no key but the
        caller passed one) is reported as
        :class:`PlanCancelIdempotencyKeyMismatchError` ONLY when the
        ``IntegrityError`` is the partial-unique
        ``uq_ep_active_cancel_idempotency_key`` violation; other
        integrity errors (transient deadlocks, foreign-key checks)
        fall through to :class:`PlanConcurrentChangeError` so callers
        can retry without declaring their key permanently unusable.

        Reload uses ``datetime.now(UTC)`` rather than the loser's
        ``bus_time`` because the winner's SCD2 row has a strictly later
        ``timestamp``; querying with the stale ``bus_time`` would still
        see the OLD active row and the reclassifier would mis-route as
        a generic concurrent change.
        """
        as_of = datetime.now(UTC)
        latest = await repo.get_execution_plan(plan_public_id, as_of=as_of)
        if latest is None:
            return None
        existing_key = latest.get("cancel_idempotency_key")
        replay_match = (
            idempotency_key is not None
            and existing_key is not None
            and existing_key == idempotency_key
        )
        if replay_match:
            return latest
        if (
            idempotency_key is not None
            and existing_key is not None
            and existing_key != idempotency_key
        ):
            raise PlanCancelIdempotencyKeyMismatchError(plan_public_id)
        if latest["status"] in _TERMINAL_STATUSES:
            raise PlanAlreadyTerminalError(plan_public_id, latest["status"])
        if latest["status"] == _CANCEL_REQUESTED_STATUS:
            raise PlanCancelInProgressError(plan_public_id)
        if (
            idempotency_key is not None
            and existing_key is None
            and _is_cancel_idempotency_key_unique_violation(cause)
        ):
            raise PlanCancelIdempotencyKeyMismatchError(plan_public_id)
        return None

    @staticmethod
    async def _reclassify_post_caps_rejection(
        *,
        repo: Repository,
        plan_public_id: str,
        idempotency_key: str | None,
    ) -> ExecutionPlanRow | None:
        """Reclassify a caps rejection against the post-rejection plan state.

        Mirrors the priority order of :meth:`_reclassify_race_loser`
        (minus the unique-violation check, which is irrelevant after a
        caps gate rejection): same key → return row (replay success);
        different existing key → ``IdempotencyKeyMismatchError``;
        terminal status → ``AlreadyTerminalError``;
        ``cancel_requested`` → ``InProgressError``; otherwise return
        ``None`` so the caller re-raises the original
        :class:`CapsViolationError`.

        Without this step a slow caller hitting the
        ``max_cancels_per_minute`` cap behind a concurrent winner would
        surface ``caps_violation`` even when the actual contract
        outcome is ``idempotency_key_conflict`` /
        ``already_terminal`` / ``cancel_in_progress`` — i.e., the
        cancel state already moved past their attempt.
        """
        latest = await repo.get_execution_plan(plan_public_id, as_of=datetime.now(UTC))
        if latest is None:
            return None
        existing_key = latest.get("cancel_idempotency_key")
        if (
            idempotency_key is not None
            and existing_key is not None
            and existing_key == idempotency_key
        ):
            return latest
        if (
            idempotency_key is not None
            and existing_key is not None
            and existing_key != idempotency_key
        ):
            raise PlanCancelIdempotencyKeyMismatchError(plan_public_id)
        if latest["status"] in _TERMINAL_STATUSES:
            raise PlanAlreadyTerminalError(plan_public_id, latest["status"])
        if latest["status"] == _CANCEL_REQUESTED_STATUS:
            raise PlanCancelInProgressError(plan_public_id)
        return None

    @staticmethod
    async def _compensate_failed_cancel(
        *,
        repo: Repository,
        plan_public_id: str,
        bus_time: datetime,
        session_id: str,
        tracker: SequenceTracker,
        exc: BaseException,
    ) -> None:
        """Mark plan ``failed`` after a cancel-command insert error.

        Best-effort compensation: a secondary failure here is logged but
        does not mask the original cause; PlanExecutorService recovery
        re-emits the cancel on restart per existing semantics.
        """
        logger.error("Failed to insert cancel command for plan {}: {}", plan_public_id, exc)
        try:
            await repo.update_execution_plan_status(
                public_id=plan_public_id,
                new_status="failed",
                bus_time=bus_time,
                session_id=session_id,
                sequence_id=tracker.next_sequence(_CANCEL_STREAM),
                last_error=f"Cancel command insert failed: {exc}",
            )
        except Exception as comp_exc:
            logger.error(
                "Failed to compensate plan {} to failed after cancel insert "
                "error: {}; PlanExecutorService recovery re-emits the cancel "
                "on restart",
                plan_public_id,
                comp_exc,
            )
