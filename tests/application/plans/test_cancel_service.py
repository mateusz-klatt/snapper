"""Tests for :class:`PlansCancelService`.

The service is the domain-level cancel-by-plan-public-id facade that
the MCP ``cancel_order`` tool calls. REST does not call this service;
it still uses its own legacy helper in
:mod:`snapper.server.order_routes`. These tests exercise the service
in isolation against an in-memory mock repository.
"""

import asyncio
import datetime as dt
import sqlite3
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import uuid7

import pytest
from asyncpg.exceptions import UniqueViolationError
from sqlalchemy import select
from sqlalchemy.dialects.postgresql.asyncpg import AsyncAdapt_asyncpg_dbapi
from sqlalchemy.exc import IntegrityError

from snapper.application.plans import cancel_service
from snapper.application.plans.cancel_service import PlanAlreadyTerminalError
from snapper.application.plans.cancel_service import PlanCancelEmitError
from snapper.application.plans.cancel_service import PlanCancelIdempotencyKeyMismatchError
from snapper.application.plans.cancel_service import PlanCancelInProgressError
from snapper.application.plans.cancel_service import PlanConcurrentChangeError
from snapper.application.plans.cancel_service import PlanNotFoundError
from snapper.application.plans.cancel_service import PlansCancelService
from snapper.application.plans.cancel_service import PlanScopeError
from snapper.application.plans.cancel_service import _is_cancel_idempotency_key_unique_violation
from snapper.application.plans.service import PlanExecutorService
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.submission import TradeCommandSubmission
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.models import TradeCommand
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import ExecutionPlanInsertRow
from snapper.data.repository_types import VenueEventInsertRow
from snapper.messaging.infrastructure.publisher import SequenceTracker


def _real_sqlite_cancel_key_violation() -> sqlite3.IntegrityError:
    """Return the error real SQLite raises for a duplicate active cancel key.

    Returns:
        The driver error from a partial unique index shaped like
        ``uq_ep_active_cancel_idempotency_key``.
    """
    connection = sqlite3.connect(":memory:")
    connection.execute(
        "CREATE TABLE execution_plans "
        "(id INTEGER, operator_public_id TEXT, cancel_idempotency_key TEXT, status TEXT)"
    )
    connection.execute(
        "CREATE UNIQUE INDEX uq_ep_active_cancel_idempotency_key "
        "ON execution_plans (operator_public_id, cancel_idempotency_key) "
        "WHERE cancel_idempotency_key IS NOT NULL AND status = 'active'"
    )
    connection.execute("INSERT INTO execution_plans VALUES (1, 'op', 'key', 'active')")
    try:
        connection.execute("INSERT INTO execution_plans VALUES (2, 'op', 'key', 'active')")
    except sqlite3.IntegrityError as error:
        return error
    finally:
        connection.close()
    raise AssertionError("SQLite accepted a duplicate active cancel key")


def _make_plan(
    *,
    public_id: str = "plan-1",
    status: str = "active",
    cancel_idempotency_key: str | None = None,
    wallet_public_id: str = "wallet-1",
    operator_public_id: str | None = "op-1",
    child_client_order_id: str | None = "cid-1",
    native_instrument: str | None = "BTC-USD",
) -> dict[str, Any]:
    """Build a minimal :class:`ExecutionPlanRow` dict for service tests."""
    now = datetime(2026, 4, 27, tzinfo=UTC)
    params: dict[str, Any] = {}
    if child_client_order_id is not None:
        params["child_client_order_id"] = child_client_order_id
    if native_instrument is not None:
        params["native_instrument"] = native_instrument
    return {
        "public_id": public_id,
        "timestamp": now,
        "session_id": "s",
        "sequence_id": 1,
        "plan_type": "manual_once",
        "created_by_user_id": "user-1",
        "created_by_strategy": None,
        "created_via": "api",
        "instrument_public_id": "inst-1",
        "exchange": "kraken",
        "mode": "live",
        "shard_key": "kraken.BTC-USD.live",
        "wallet_public_id": wallet_public_id,
        "operator_public_id": operator_public_id,
        "total_quantity": 1.0,
        "filled_quantity": 0.0,
        "side": "buy",
        "parent_plan_public_id": None,
        "position_cycle_public_id": None,
        "params": params,
        "status": status,
        "created_at": now,
        "started_at": None,
        "completed_at": None,
        "expires_at": None,
        "cancel_requested_at": None,
        "last_evaluated_at": None,
        "last_error": None,
        "idempotency_key": "create-key-1",
        "cancel_idempotency_key": cancel_idempotency_key,
    }


def _make_principal(
    role: UserRole = UserRole.AI_DELEGATE,
    operator_public_ids: list[str] | None = None,
) -> AuthPrincipal:
    """Build an :class:`AuthPrincipal` for service tests."""
    return AuthPrincipal(
        username="caller",
        role=role,
        user_public_id="user-1",
        operator_public_ids=operator_public_ids if operator_public_ids is not None else ["op-1"],
        primary_operator_public_id="op-1",
    )


def _make_tracker() -> SequenceTracker:
    """Fresh tracker per test (deterministic sequence numbers)."""
    return SequenceTracker()


def _admit_enforcer() -> Any:
    """Build a caps enforcer whose ``guard`` admits the submission."""

    @asynccontextmanager
    async def _admit(submission: TradeCommandSubmission) -> AsyncIterator[None]:
        del submission
        yield None

    enforcer = MagicMock(spec=TradingCapsEnforcer)
    enforcer.guard = _admit
    return enforcer


def _reject_enforcer() -> Any:
    """Build a caps enforcer whose ``guard`` raises :class:`CapsViolationError`."""

    @asynccontextmanager
    async def _reject(submission: TradeCommandSubmission) -> AsyncIterator[None]:
        """Asynccontextmanager body that raises before reaching the yield."""
        del submission
        raise CapsViolationError(
            cap_type="cancel_rate", attempted=11, limit=10, detail="too many cancels"
        )
        yield None

    enforcer = MagicMock(spec=TradingCapsEnforcer)
    enforcer.guard = _reject
    return enforcer


def _build_repo(
    *,
    plan: dict[str, Any] | None,
    accessible_wallets: list[str] | None = None,
    update_returns: int | None = 99,
    exchange_order_id: str | None = "exo-1",
    insert_command_raises: BaseException | None = None,
    claim_outcome: str = "claimed",
    claim_plan: dict[str, Any] | None | str = "_default",
    claim_raises: BaseException | None = None,
) -> Any:
    """Build a mock :class:`Repository` parameterised for the test.

    The cancel-claim CAS method (``claim_execution_plan_cancel``) is
    mocked separately from the legacy SCD2
    ``update_execution_plan_status``: the service path now goes through
    the CAS, but the compensation path on a failed cancel-command
    insert still uses the legacy SCD2 builder.
    """
    repo = AsyncMock()
    repo.get_execution_plan = AsyncMock(return_value=plan)
    repo.list_accessible_wallets_for_operators = AsyncMock(
        return_value=[{"public_id": w} for w in (accessible_wallets or ["wallet-1"])]
    )
    repo.update_execution_plan_status = AsyncMock(return_value=update_returns)
    repo.get_exchange_order_id_for_client_order_id = AsyncMock(return_value=exchange_order_id)
    if insert_command_raises is not None:
        repo.insert_trade_command = AsyncMock(side_effect=insert_command_raises)
    else:
        repo.insert_trade_command = AsyncMock(return_value=(1, "cmd-cancel-1"))
    if claim_raises is not None:
        repo.claim_execution_plan_cancel = AsyncMock(side_effect=claim_raises)
    else:
        if claim_plan == "_default":
            claim_plan_dict: dict[str, Any] | None = (
                _make_plan(status="cancel_requested", cancel_idempotency_key="key-1")
                if plan is not None
                else None
            )
        else:
            claim_plan_dict = claim_plan
        repo.claim_execution_plan_cancel = AsyncMock(
            return_value={"outcome": claim_outcome, "plan": claim_plan_dict}
        )
    return repo


class TestPlansCancelService:
    """Coverage for the cancel-by-plan-public-id flow."""

    @pytest.mark.asyncio
    async def test_happy_path_with_child_command(self) -> None:
        """Active plan with child order → caps guard + CAS claim + cancel emit."""
        plan = _make_plan(status="active")
        cancelled = _make_plan(status="cancel_requested", cancel_idempotency_key="key-1")
        repo = _build_repo(plan=plan, claim_plan=cancelled)
        repo.get_execution_plan.side_effect = [plan, cancelled]
        result = await PlansCancelService.cancel_by_plan_public_id(
            plan_public_id="plan-1",
            idempotency_key="key-1",
            principal=_make_principal(),
            repo=repo,
            tracker=_make_tracker(),
            caps_enforcer=_admit_enforcer(),
        )
        assert result["status"] == "cancel_requested"
        assert result["cancel_idempotency_key"] == "key-1"
        repo.claim_execution_plan_cancel.assert_awaited_once()
        repo.insert_trade_command.assert_awaited_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("venue_order_id", [None, "replacement-order"])
    async def test_protective_cancel_targets_claimed_replacement(
        self, venue_order_id: str | None
    ) -> None:
        """Cancel the replacement selected by the claim.

        Given an initial read with the previous child,
        When cancellation claims the replacement revision,
        Then it targets the replacement only and waits if its Kraken ACK is pending.
        """
        plan = _make_plan(child_client_order_id="previous")
        plan["plan_type"] = "bracket"
        claimed = {
            **plan,
            "status": "cancel_requested",
            "params": {
                "child_client_order_ids": ["replacement"],
                "native_instrument": "BTC-USD",
            },
        }
        repo = _build_repo(plan=plan, claim_plan=claimed, exchange_order_id=venue_order_id)
        repo.get_active_create_command_by_client_order_id = AsyncMock(return_value=None)
        repo.get_order_lifecycle_events = AsyncMock(return_value=[])

        result = await PlansCancelService.cancel_by_plan_public_id(
            plan_public_id="plan-1",
            idempotency_key="key-1",
            principal=_make_principal(),
            repo=repo,
            tracker=_make_tracker(),
            caps_enforcer=_admit_enforcer(),
        )

        assert result == claimed
        repo.get_execution_plan.assert_awaited_once()
        repo.get_exchange_order_id_for_client_order_id.assert_awaited_once()
        assert repo.get_exchange_order_id_for_client_order_id.await_args.args[0] == "replacement"
        repo.insert_trade_command.assert_awaited_once()
        command = repo.insert_trade_command.await_args.args[0]
        assert command["client_order_id"] == "replacement"
        assert command["exchange_order_id"] == venue_order_id
        assert command["status"] == ("created" if venue_order_id else "awaiting_target")

    @pytest.mark.asyncio
    async def test_protective_cancel_omits_venue_cancel_for_proven_unsent_child(self) -> None:
        """Cancel locally when the wallet fence proves the replacement never sent.

        Given a protective replacement with a permanent local cancel claim,
        When the venue cancel service receives the terminal claim,
        Then it returns the cancelled plan without inserting a cancel command.
        """
        plan = _make_plan(child_client_order_id=None)
        plan["plan_type"] = "bracket"
        plan["params"]["child_client_order_ids"] = ["replacement"]
        claimed = {**plan, "status": "cancelled"}
        repo = _build_repo(plan=plan)
        repo.claim_execution_plan_cancel.return_value = {
            "outcome": "claimed",
            "plan": claimed,
            "protective_child_unsent": True,
        }

        result = await PlansCancelService.cancel_by_plan_public_id(
            plan_public_id="plan-1",
            idempotency_key="key-1",
            principal=_make_principal(),
            repo=repo,
            tracker=_make_tracker(),
            caps_enforcer=_admit_enforcer(),
        )

        assert result == claimed
        assert result["status"] == "cancelled"
        repo.get_exchange_order_id_for_client_order_id.assert_not_awaited()
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_protective_cancel_replays_claim_without_venue_command(self) -> None:
        """Replay the same protective cancel key after a concurrent claim.

        Given a stale plan read and a concurrent cancel with the same key,
        When the protective cancel reaches the claim,
        Then it returns the existing plan without creating a second venue cancel.
        """
        plan = _make_plan()
        plan["plan_type"] = "bracket"
        cancelled = {**plan, "status": "cancelled", "cancel_idempotency_key": "key-1"}
        repo = _build_repo(plan=plan, claim_outcome="replay", claim_plan=cancelled)

        result = await PlansCancelService.cancel_by_plan_public_id(
            plan_public_id="plan-1",
            idempotency_key="key-1",
            principal=_make_principal(),
            repo=repo,
            tracker=_make_tracker(),
            caps_enforcer=_admit_enforcer(),
        )

        assert result == cancelled
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_protective_cancel_keeps_claim_when_venue_command_insert_fails(self) -> None:
        """Keep the cancellation intent recoverable after an outbox failure.

        Given a protective cancel claim for a possibly working venue order,
        When persisting the venue cancel fails,
        Then the service raises an emit error and the plan remains cancel requested.
        """
        plan = _make_plan()
        plan["plan_type"] = "trailing_stop"
        claimed = {**plan, "status": "cancel_requested"}
        failure = RuntimeError("could not persist venue cancel")
        repo = _build_repo(plan=plan, claim_plan=claimed, insert_command_raises=failure)

        with pytest.raises(PlanCancelEmitError) as raised:
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="key-1",
                principal=_make_principal(),
                repo=repo,
                tracker=_make_tracker(),
                caps_enforcer=_admit_enforcer(),
            )

        assert raised.value.__cause__ is failure
        repo.update_execution_plan_status.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("missing_child", [False, True])
    async def test_protective_cancel_without_exact_target_keeps_claim(
        self, missing_child: bool
    ) -> None:
        """Require both an exact child and its instrument for a venue cancel.

        Given a claimed protective plan with an incomplete target identity,
        When it has neither an exact child nor a native instrument for that child,
        Then it retains the claim without guessing the venue cancel target.
        """
        plan = _make_plan()
        plan["plan_type"] = "bracket"
        claimed = {**plan, "status": "cancel_requested", "params": dict(plan["params"])}
        absent_param = "child_client_order_id" if missing_child else "native_instrument"
        claimed["params"].pop(absent_param)
        repo = _build_repo(plan=plan, claim_plan=claimed)

        result = await PlansCancelService.cancel_by_plan_public_id(
            plan_public_id="plan-1",
            idempotency_key="key-1",
            principal=_make_principal(),
            repo=repo,
            tracker=_make_tracker(),
            caps_enforcer=_admit_enforcer(),
        )

        assert result == claimed
        repo.get_exchange_order_id_for_client_order_id.assert_not_awaited()
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("same_key", [False, True])
    async def test_protective_cancel_cap_rejection_checks_for_replay(self, same_key: bool) -> None:
        """Let an idempotent retry inherit a concurrent protective cancellation.

        Given a protective cancel request denied by the cancel rate cap,
        When the active plan is reloaded to check for a concurrent claim,
        Then only a matching key returns a cancellation instead of the cap violation.
        """
        plan = _make_plan()
        plan["plan_type"] = "bracket"
        current = {**plan, "status": "cancelled", "cancel_idempotency_key": "key-1"}
        repo = _build_repo(plan=plan)
        repo.get_execution_plan.side_effect = [plan, current if same_key else plan]
        cancellation = PlansCancelService.cancel_by_plan_public_id(
            plan_public_id="plan-1",
            idempotency_key="key-1",
            principal=_make_principal(),
            repo=repo,
            tracker=_make_tracker(),
            caps_enforcer=_reject_enforcer(),
        )

        if same_key:
            assert await cancellation == current
        else:
            with pytest.raises(CapsViolationError):
                await cancellation
        repo.claim_execution_plan_cancel.assert_not_awaited()
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_plan_not_found_raises(self) -> None:
        """Missing plan → :class:`PlanNotFoundError`."""
        repo = _build_repo(plan=None)
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        admitting_enforcer = _admit_enforcer()
        with pytest.raises(PlanNotFoundError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="missing",
                idempotency_key="key-1",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=admitting_enforcer,
            )

    @pytest.mark.asyncio
    async def test_wallet_outside_scope_raises(self) -> None:
        """Plan whose wallet is not accessible → :class:`PlanScopeError`."""
        plan = _make_plan(wallet_public_id="wallet-X")
        repo = _build_repo(plan=plan, accessible_wallets=["wallet-1"])
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        admitting_enforcer = _admit_enforcer()
        with pytest.raises(PlanScopeError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="key-1",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=admitting_enforcer,
            )
        repo.update_execution_plan_status.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_admin_bypasses_scope_check(self) -> None:
        """ADMIN principal skips :meth:`list_accessible_wallets_for_operators`."""
        plan = _make_plan(wallet_public_id="wallet-X")
        cancelled = _make_plan(status="cancel_requested", wallet_public_id="wallet-X")
        repo = _build_repo(plan=plan)
        repo.get_execution_plan.side_effect = [plan, cancelled]
        await PlansCancelService.cancel_by_plan_public_id(
            plan_public_id="plan-1",
            idempotency_key="key-1",
            principal=_make_principal(role=UserRole.ADMIN),
            repo=repo,
            tracker=_make_tracker(),
            caps_enforcer=_admit_enforcer(),
        )
        repo.list_accessible_wallets_for_operators.assert_not_called()

    @pytest.mark.asyncio
    async def test_terminal_plan_raises(self) -> None:
        """Terminal plan → :class:`PlanAlreadyTerminalError`."""
        plan = _make_plan(status="cancelled")
        repo = _build_repo(plan=plan)
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        admitting_enforcer = _admit_enforcer()
        with pytest.raises(PlanAlreadyTerminalError) as exc:
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="key-new",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=admitting_enforcer,
            )
        assert exc.value.status == "cancelled"

    @pytest.mark.asyncio
    async def test_idempotency_replay_returns_current_state(self) -> None:
        """Same key + plan already has it → return current row, no re-execute."""
        plan = _make_plan(status="cancel_requested", cancel_idempotency_key="key-1")
        repo = _build_repo(plan=plan)
        result = await PlansCancelService.cancel_by_plan_public_id(
            plan_public_id="plan-1",
            idempotency_key="key-1",
            principal=_make_principal(),
            repo=repo,
            tracker=_make_tracker(),
            caps_enforcer=_admit_enforcer(),
        )
        assert result["public_id"] == plan["public_id"]
        repo.update_execution_plan_status.assert_not_awaited()
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_idempotency_replay_on_terminal_plan_returns_state(self) -> None:
        """Replay key matches even when plan is terminal — caller learns final state."""
        plan = _make_plan(status="cancelled", cancel_idempotency_key="key-1")
        repo = _build_repo(plan=plan)
        result = await PlansCancelService.cancel_by_plan_public_id(
            plan_public_id="plan-1",
            idempotency_key="key-1",
            principal=_make_principal(),
            repo=repo,
            tracker=_make_tracker(),
            caps_enforcer=_admit_enforcer(),
        )
        assert result["status"] == "cancelled"

    @pytest.mark.asyncio
    async def test_different_idempotency_key_raises_mismatch(self) -> None:
        """Plan claimed key A; caller supplies key B → mismatch."""
        plan = _make_plan(status="cancel_requested", cancel_idempotency_key="key-A")
        repo = _build_repo(plan=plan)
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        admitting_enforcer = _admit_enforcer()
        with pytest.raises(PlanCancelIdempotencyKeyMismatchError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="key-B",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=admitting_enforcer,
            )

    @pytest.mark.asyncio
    async def test_cancel_in_progress_without_key_raises(self) -> None:
        """Plan in cancel_requested but no key yet → InProgress error."""
        plan = _make_plan(status="cancel_requested", cancel_idempotency_key=None)
        repo = _build_repo(plan=plan)
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        admitting_enforcer = _admit_enforcer()
        with pytest.raises(PlanCancelInProgressError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="key-1",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=admitting_enforcer,
            )

    @pytest.mark.asyncio
    async def test_concurrent_change_during_transition(self) -> None:
        """CAS returns ``not_found`` → :class:`PlanConcurrentChangeError`."""
        plan = _make_plan(status="active")
        repo = _build_repo(plan=plan, claim_outcome="not_found", claim_plan=None)
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        admitting_enforcer = _admit_enforcer()
        with pytest.raises(PlanConcurrentChangeError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="key-1",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=admitting_enforcer,
            )

    @pytest.mark.asyncio
    async def test_caps_violation_propagates(self) -> None:
        """Caps enforcer rejects → :class:`CapsViolationError` re-raised."""
        plan = _make_plan(status="active")
        repo = _build_repo(plan=plan)
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        rejecting_enforcer = _reject_enforcer()
        with pytest.raises(CapsViolationError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="key-1",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=rejecting_enforcer,
            )

    @pytest.mark.asyncio
    async def test_cancel_command_emit_failure_compensates_to_failed(self) -> None:
        """Insert failure → plan compensated to ``failed`` + :class:`PlanCancelEmitError`."""
        plan = _make_plan(status="active")
        repo = _build_repo(
            plan=plan,
            insert_command_raises=IntegrityError("stmt", {}, Exception("dup-cmd")),
        )
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        admitting_enforcer = _admit_enforcer()
        with pytest.raises(PlanCancelEmitError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="key-1",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=admitting_enforcer,
            )
        repo.update_execution_plan_status.assert_awaited_once()
        compensation_kwargs = repo.update_execution_plan_status.await_args.kwargs
        assert compensation_kwargs["new_status"] == "failed"

    @pytest.mark.asyncio
    async def test_compensation_failure_does_not_mask_emit_error(self) -> None:
        """Best-effort compensation: secondary failure logged but original cause raised."""
        plan = _make_plan(status="active")
        repo = _build_repo(
            plan=plan,
            insert_command_raises=IntegrityError("stmt", {}, Exception("dup-cmd")),
        )
        repo.update_execution_plan_status = AsyncMock(side_effect=RuntimeError("compensate failed"))
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        admitting_enforcer = _admit_enforcer()
        with pytest.raises(PlanCancelEmitError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="key-1",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=admitting_enforcer,
            )

    @pytest.mark.asyncio
    async def test_plan_without_child_skips_cancel_command(self) -> None:
        """Plan without child_client_order_id → status transition only, no command emit."""
        plan = _make_plan(status="active", child_client_order_id=None, native_instrument=None)
        cancelled = _make_plan(
            status="cancel_requested", child_client_order_id=None, native_instrument=None
        )
        repo = _build_repo(plan=plan)
        repo.get_execution_plan.side_effect = [plan, cancelled]
        result = await PlansCancelService.cancel_by_plan_public_id(
            plan_public_id="plan-1",
            idempotency_key="key-1",
            principal=_make_principal(),
            repo=repo,
            tracker=_make_tracker(),
            caps_enforcer=_admit_enforcer(),
        )
        assert result["status"] == "cancel_requested"
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_updated_plan_disappears_raises_emit_error(self) -> None:
        """Reload returns None after transition → :class:`PlanCancelEmitError`."""
        plan = _make_plan(status="active", child_client_order_id=None, native_instrument=None)
        repo = _build_repo(plan=plan)
        repo.get_execution_plan.side_effect = [plan, None]
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        admitting_enforcer = _admit_enforcer()
        with pytest.raises(PlanCancelEmitError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="key-1",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=admitting_enforcer,
            )

    @pytest.mark.asyncio
    async def test_idempotency_replay_when_no_caller_key(self) -> None:
        """Caller passes ``None`` key → no replay short-circuit; proceed normally."""
        plan = _make_plan(status="active")
        cancelled = _make_plan(status="cancel_requested")
        repo = _build_repo(plan=plan)
        repo.get_execution_plan.side_effect = [plan, cancelled]
        result = await PlansCancelService.cancel_by_plan_public_id(
            plan_public_id="plan-1",
            idempotency_key=None,
            principal=_make_principal(),
            repo=repo,
            tracker=_make_tracker(),
            caps_enforcer=_admit_enforcer(),
        )
        assert result["status"] == "cancel_requested"


def test_compensate_module_logs_secondary_failure(caplog: Any) -> None:
    """Direct invocation of :meth:`PlansCancelService._compensate_failed_cancel`.

    Given: a repository whose ``update_execution_plan_status`` raises
        :class:`RuntimeError` during the compensation write,
    When: the helper is driven directly,
    Then: the secondary-failure logging branch is exercised (best-effort
        compensation does not propagate a secondary error so the
        original cancel-emit cause stays the visible one).
    """
    repo = AsyncMock()
    repo.update_execution_plan_status = AsyncMock(side_effect=RuntimeError("comp-fail"))
    tracker = _make_tracker()

    async def _drive() -> None:
        await PlansCancelService._compensate_failed_cancel(
            repo=repo,
            plan_public_id="plan-x",
            bus_time=dt.datetime.now(dt.UTC),
            session_id="s",
            tracker=tracker,
            exc=Exception("orig"),
        )

    asyncio.run(_drive())
    repo.update_execution_plan_status.assert_awaited_once()


class TestPlansCancelServiceR1:
    """Follow-up coverage for the cancel-claim race-reclassification paths."""

    @pytest.mark.asyncio
    async def test_cancel_command_stamps_source_surface_mcp(self) -> None:
        """Cancel TradeCommand carries ``source_surface='mcp'``.

        Given: an active plan with a child order,
        When: :meth:`PlansCancelService.cancel_by_plan_public_id` emits
            the cancel command,
        Then: the inserted ``TradeCommandInsertRow`` carries
            ``source_surface='mcp'`` so audit can attribute the cancel
            to the MCP transport instead of the schema-default ``rest``.
        """
        plan = _make_plan(status="active")
        cancelled = _make_plan(status="cancel_requested", cancel_idempotency_key="key-1")
        repo = _build_repo(plan=plan)
        repo.get_execution_plan.side_effect = [plan, cancelled]
        await PlansCancelService.cancel_by_plan_public_id(
            plan_public_id="plan-1",
            idempotency_key="key-1",
            principal=_make_principal(),
            repo=repo,
            tracker=_make_tracker(),
            caps_enforcer=_admit_enforcer(),
        )
        cmd_row = repo.insert_trade_command.await_args.args[0]
        assert cmd_row["source_surface"] == "mcp"

    @pytest.mark.asyncio
    async def test_non_integrity_insert_failure_compensates_and_raises(self) -> None:
        """Arbitrary insert exception → compensate + PlanCancelEmitError.

        Given: a repository that raises ``RuntimeError`` (NOT an
            :class:`IntegrityError`) on ``insert_trade_command``,
        When: the cancel emit runs,
        Then: the plan is still compensated to ``failed`` (best-effort)
            AND the caller receives :class:`PlanCancelEmitError` so the
            MCP envelope path can map to ``service_unavailable``.
            Without this, REST behaviour was equivalent (catches
            generic ``Exception``) but the service used to only catch
            ``IntegrityError``.
        """
        plan = _make_plan(status="active")
        repo = _build_repo(
            plan=plan,
            insert_command_raises=RuntimeError("connection reset"),
        )
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        admitting_enforcer = _admit_enforcer()
        with pytest.raises(PlanCancelEmitError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="key-1",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=admitting_enforcer,
            )
        repo.update_execution_plan_status.assert_awaited_once()
        compensation_kwargs = repo.update_execution_plan_status.await_args.kwargs
        assert compensation_kwargs["new_status"] == "failed"

    @pytest.mark.asyncio
    async def test_race_loser_with_different_key_reclassifies_to_mismatch(self) -> None:
        """Race loser with conflicting key → IdempotencyKeyMismatchError.

        Given: two callers with different keys race a plan with no
            ``cancel_idempotency_key`` yet — the SCD2 update raises
            :class:`IntegrityError` for the loser because the partial
            unique index ``uq_ep_active_cancel_idempotency_key`` admits
            only the winner's row,
        When: the loser's ``update_execution_plan_status`` call
            surfaces the integrity error,
        Then: the service reloads the plan and reclassifies — different
            key now claimed → :class:`PlanCancelIdempotencyKeyMismatchError`.
            Original behaviour leaked the raw IntegrityError.
        """
        plan_pre = _make_plan(status="active", cancel_idempotency_key=None)
        plan_post = _make_plan(status="cancel_requested", cancel_idempotency_key="winner-key")
        repo = _build_repo(plan=plan_pre, claim_outcome="key_mismatch", claim_plan=plan_post)
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        admitting_enforcer = _admit_enforcer()
        with pytest.raises(PlanCancelIdempotencyKeyMismatchError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="loser-key",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=admitting_enforcer,
            )

    @pytest.mark.asyncio
    async def test_race_loser_terminal_post_reload_with_no_key_reclassifies(self) -> None:
        """Race loser sees a terminal plan w/ no key → AlreadyTerminalError.

        Given: the loser's SCD2 update fails AND the post-reload plan
            shows a terminal status with NO ``cancel_idempotency_key``
            (a REST-initiated cancel without a key won the race and ran
            to terminal),
        When: the loser reloads,
        Then: :class:`PlanAlreadyTerminalError` is raised.
        """
        plan_pre = _make_plan(status="active")
        plan_terminal = _make_plan(status="cancelled", cancel_idempotency_key=None)
        repo = _build_repo(plan=plan_pre, claim_outcome="terminal", claim_plan=plan_terminal)
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        admitting_enforcer = _admit_enforcer()
        with pytest.raises(PlanAlreadyTerminalError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="loser-key",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=admitting_enforcer,
            )

    @pytest.mark.asyncio
    async def test_race_loser_against_keyless_cancel_reclassifies_to_in_progress(
        self,
    ) -> None:
        """post-reload shows cancel_requested w/ no key → InProgress.

        Given: the loser's SCD2 update fails AND the post-reload plan
            is in ``cancel_requested`` with NO ``cancel_idempotency_key``
            (a REST-initiated cancel with no key claimed first),
        When: the loser reloads,
        Then: :class:`PlanCancelInProgressError` is raised so the
            caller learns the cancel is already in flight without a
            replay handle for them.
        """
        plan_pre = _make_plan(status="active")
        plan_in_progress = _make_plan(status="cancel_requested", cancel_idempotency_key=None)
        repo = _build_repo(plan=plan_pre, claim_outcome="in_progress", claim_plan=plan_in_progress)
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        admitting_enforcer = _admit_enforcer()
        with pytest.raises(PlanCancelInProgressError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="loser-key",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=admitting_enforcer,
            )

    @pytest.mark.asyncio
    async def test_race_loser_with_matching_key_after_reload_returns_replay_success(
        self,
    ) -> None:
        """post-reload key matches caller → idempotent replay success.

        Given: two callers send the SAME ``cancel_idempotency_key``
            concurrently; the first wins and writes the SCD2 cancel
            row; the second's :class:`IntegrityError` lands at the
            partial-unique index,
        When: the loser reloads,
        Then: the post-race row carries the matching key, so the
            reclassifier returns it as a replay-success row,
            ``_claim_cancel_transition`` short-circuits the caller's
            ``insert_trade_command`` step, and the service returns the
            current row WITHOUT raising. This honours the
            idempotent-replay contract.
        """
        plan_pre = _make_plan(status="active")
        plan_post = _make_plan(status="cancel_requested", cancel_idempotency_key="loser-key")
        repo = _build_repo(plan=plan_pre, claim_outcome="replay", claim_plan=plan_post)
        result = await PlansCancelService.cancel_by_plan_public_id(
            plan_public_id="plan-1",
            idempotency_key="loser-key",
            principal=_make_principal(),
            repo=repo,
            tracker=_make_tracker(),
            caps_enforcer=_admit_enforcer(),
        )
        assert result["public_id"] == plan_pre["public_id"]
        assert result["cancel_idempotency_key"] == "loser-key"
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_race_loser_post_reload_still_active_signals_cross_plan_conflict(
        self,
    ) -> None:
        """post-reload plan still active w/ no key → cross-plan reuse.

        Given: the SCD2 update raises an :class:`IntegrityError` AND
            the post-reload plan is still in an actionable status
            with no ``cancel_idempotency_key`` claimed,
        When: the reclassifier reloads,
        Then: the IntegrityError MUST have come from the
            partial-unique index ``uq_ep_active_cancel_idempotency_key``
            on ``(operator_public_id, cancel_idempotency_key)`` —
            i.e., another plan under the same operator already claimed
            this key. Mapping to :class:`PlanCancelIdempotencyKeyMismatchError`
            tells the caller their key is unusable here; retrying
            wouldn't change that.
        """
        plan_pre = _make_plan(status="active")
        plan_post = _make_plan(status="active", cancel_idempotency_key=None)
        repo = _build_repo(
            plan=plan_pre,
            claim_raises=IntegrityError(
                "stmt",
                {},
                _real_sqlite_cancel_key_violation(),
            ),
        )
        repo.get_execution_plan.side_effect = [plan_pre, plan_post]
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        admitting_enforcer = _admit_enforcer()
        with pytest.raises(PlanCancelIdempotencyKeyMismatchError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="loser-key",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=admitting_enforcer,
            )

    @pytest.mark.asyncio
    async def test_race_loser_non_unique_integrity_falls_through_to_concurrent_change(
        self,
    ) -> None:
        """non-unique IntegrityError + caller key → fall-through.

        Given: the SCD2 update raises an :class:`IntegrityError` whose
            cause does NOT carry the
            ``uq_ep_active_cancel_idempotency_key`` constraint name
            (e.g., a foreign-key violation, a transient deadlock
            translated to IntegrityError),
        When: the reclassifier reloads and the post-race plan is still
            active without a key,
        Then: the cross-plan-key-reuse inference is skipped because we
            cannot confirm the partial-unique index was the offender.
            The helper falls through, and
            ``_claim_cancel_transition`` raises
            :class:`PlanConcurrentChangeError` so callers can retry.
        """
        plan_pre = _make_plan(status="active")
        plan_post = _make_plan(status="active", cancel_idempotency_key=None)
        repo = _build_repo(
            plan=plan_pre,
            claim_raises=IntegrityError("stmt", {}, Exception("FOREIGN KEY constraint failed")),
        )
        repo.get_execution_plan.side_effect = [plan_pre, plan_post]
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        admitting_enforcer = _admit_enforcer()
        with pytest.raises(PlanConcurrentChangeError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="loser-key",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=admitting_enforcer,
            )

    @pytest.mark.asyncio
    async def test_caps_violation_with_replay_returns_success(self) -> None:
        """Caps rejection w/ same-key replay match → success.

        Given: a same-key concurrent caller's first call already
            claimed the cancel; a retry that gets rate-limited would
            normally surface :class:`CapsViolationError`,
        When: the post-race plan carries the caller's key,
        Then: the service short-circuits to a replay-success row
            instead of bubbling the caps error. Idempotent-replay
            contract.
        """
        plan_pre = _make_plan(status="active")
        plan_post = _make_plan(status="cancel_requested", cancel_idempotency_key="loser-key")
        repo = _build_repo(plan=plan_pre)
        repo.get_execution_plan.side_effect = [plan_pre, plan_post]
        result = await PlansCancelService.cancel_by_plan_public_id(
            plan_public_id="plan-1",
            idempotency_key="loser-key",
            principal=_make_principal(),
            repo=repo,
            tracker=_make_tracker(),
            caps_enforcer=_reject_enforcer(),
        )
        assert result["public_id"] == plan_pre["public_id"]
        assert result["cancel_idempotency_key"] == "loser-key"
        repo.update_execution_plan_status.assert_not_awaited()
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_caps_violation_without_replay_propagates(self) -> None:
        """Caps rejection without replay match → CapsViolationError raised.

        Given: caps rejects the cancel guard AND the post-race plan
            does NOT carry the caller's key,
        When: the service runs,
        Then: the original :class:`CapsViolationError` propagates
            unchanged (replay-success short-circuit only applies to
            same-key idempotent retries).
        """
        plan_pre = _make_plan(status="active", cancel_idempotency_key=None)
        repo = _build_repo(plan=plan_pre)
        repo.get_execution_plan.side_effect = [plan_pre, plan_pre]
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        rejecting_enforcer = _reject_enforcer()
        with pytest.raises(CapsViolationError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="caller-key",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=rejecting_enforcer,
            )

    @pytest.mark.asyncio
    async def test_caps_violation_with_different_existing_key_returns_mismatch(
        self,
    ) -> None:
        """Caps + post-rejection has DIFFERENT key → IdempotencyKeyMismatchError.

        Given: a different-key caller hits the cancel-rate cap; the
            post-rejection reload shows a winner already claimed a
            DIFFERENT key,
        When: the reclassifier inspects the post-rejection state,
        Then: maps to :class:`PlanCancelIdempotencyKeyMismatchError`
            instead of bubbling the caps error. MCP envelope is
            ``idempotency_key_conflict``, which is the contractually
            correct outcome — the caller's key cannot be claimed here.
        """
        plan_pre = _make_plan(status="active")
        plan_post = _make_plan(status="cancel_requested", cancel_idempotency_key="winner-key")
        repo = _build_repo(plan=plan_pre)
        repo.get_execution_plan.side_effect = [plan_pre, plan_post]
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        rejecting_enforcer = _reject_enforcer()
        with pytest.raises(PlanCancelIdempotencyKeyMismatchError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="loser-key",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=rejecting_enforcer,
            )

    @pytest.mark.asyncio
    async def test_caps_violation_post_rejection_terminal_returns_already_terminal(
        self,
    ) -> None:
        """Caps + post-rejection terminal → AlreadyTerminalError.

        Given: a caller hits the cap AND the winner ran the cancel to
            terminal between the caller's pre-check and the cap
            rejection,
        When: the reclassifier inspects the post-rejection state,
        Then: maps to :class:`PlanAlreadyTerminalError` instead of
            ``caps_violation``.
        """
        plan_pre = _make_plan(status="active")
        plan_terminal = _make_plan(status="cancelled", cancel_idempotency_key=None)
        repo = _build_repo(plan=plan_pre)
        repo.get_execution_plan.side_effect = [plan_pre, plan_terminal]
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        rejecting_enforcer = _reject_enforcer()
        with pytest.raises(PlanAlreadyTerminalError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="caller-key",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=rejecting_enforcer,
            )

    @pytest.mark.asyncio
    async def test_caps_violation_post_rejection_in_progress_returns_in_progress(
        self,
    ) -> None:
        """Caps + post-rejection cancel_requested w/ no key → InProgressError.

        Given: a caller hits the cap AND the post-rejection plan is in
            ``cancel_requested`` with NO key (REST-style winner
            claimed it without a key),
        When: the reclassifier inspects the post-rejection state,
        Then: maps to :class:`PlanCancelInProgressError` instead of
            ``caps_violation``.
        """
        plan_pre = _make_plan(status="active")
        plan_in_progress = _make_plan(status="cancel_requested", cancel_idempotency_key=None)
        repo = _build_repo(plan=plan_pre)
        repo.get_execution_plan.side_effect = [plan_pre, plan_in_progress]
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        rejecting_enforcer = _reject_enforcer()
        with pytest.raises(PlanCancelInProgressError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="caller-key",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=rejecting_enforcer,
            )

    @pytest.mark.asyncio
    async def test_caps_violation_with_no_caller_key_propagates(self) -> None:
        """Caller without key → caps violation always propagates.

        ``_reclassify_post_caps_rejection`` falls through (caller has
        no replay handle and the plan is still actionable), so REST-
        shaped callers that go through the service still see caps
        violations as normal failures.
        """
        plan_pre = _make_plan(status="active", cancel_idempotency_key=None)
        repo = _build_repo(plan=plan_pre)
        repo.get_execution_plan.side_effect = [plan_pre, plan_pre]
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        rejecting_enforcer = _reject_enforcer()
        with pytest.raises(CapsViolationError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key=None,
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=rejecting_enforcer,
            )

    @pytest.mark.asyncio
    async def test_caps_violation_replay_lookup_returns_none_propagates(self) -> None:
        """Caps violation + plan disappeared → caps violation propagates.

        Covers the ``latest is None`` branch in
        :meth:`_maybe_caps_replay`.
        """
        plan_pre = _make_plan(status="active")
        repo = _build_repo(plan=plan_pre)
        repo.get_execution_plan.side_effect = [plan_pre, None]
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        rejecting_enforcer = _reject_enforcer()
        with pytest.raises(CapsViolationError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="caller-key",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=rejecting_enforcer,
            )

    @pytest.mark.asyncio
    async def test_race_loser_with_no_caller_key_falls_through_to_concurrent_change(
        self,
    ) -> None:
        """Caller without a key + post-reload still active → fall-through.

        Given: a (legacy / REST) caller passes ``idempotency_key=None``
            yet the SCD2 update raises an :class:`IntegrityError`
            (e.g., from a different unique constraint) AND the
            post-reload plan is still active without a key,
        When: the reclassifier reloads,
        Then: cross-plan key-reuse cannot apply (caller has no key);
            no other branch matches; the helper returns ``None`` and
            ``_claim_cancel_transition`` raises
            :class:`PlanConcurrentChangeError`. Covers the final
            fall-through branch in :meth:`_reclassify_race_loser`.
        """
        plan_pre = _make_plan(status="active")
        plan_post = _make_plan(status="active", cancel_idempotency_key=None)
        repo = _build_repo(
            plan=plan_pre,
            claim_raises=IntegrityError("stmt", {}, Exception("transient")),
        )
        repo.get_execution_plan.side_effect = [plan_pre, plan_post]
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        admitting_enforcer = _admit_enforcer()
        with pytest.raises(PlanConcurrentChangeError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key=None,
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=admitting_enforcer,
            )

    @pytest.mark.asyncio
    async def test_race_loser_replay_on_keyless_plan_skips_command_emit(self) -> None:
        """Replay branch covered for plans without child cmd.

        Given: a plan WITHOUT ``child_client_order_id`` (so the cancel
            flow takes the no-cmd-emit branch) AND a same-key race
            loser scenario,
        When: the reclassifier returns a replay row,
        Then: the no-cmd-emit branch returns the replay row directly
            instead of falling through to a fresh
            :meth:`get_execution_plan` reload.
        """
        plan_pre = _make_plan(status="active", child_client_order_id=None, native_instrument=None)
        plan_post = _make_plan(
            status="cancel_requested",
            cancel_idempotency_key="loser-key",
            child_client_order_id=None,
            native_instrument=None,
        )
        repo = _build_repo(plan=plan_pre, claim_outcome="replay", claim_plan=plan_post)
        result = await PlansCancelService.cancel_by_plan_public_id(
            plan_public_id="plan-1",
            idempotency_key="loser-key",
            principal=_make_principal(),
            repo=repo,
            tracker=_make_tracker(),
            caps_enforcer=_admit_enforcer(),
        )
        assert result["status"] == "cancel_requested"
        assert result["cancel_idempotency_key"] == "loser-key"
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_race_loser_with_matching_key_on_terminal_plan_returns_replay(
        self,
    ) -> None:
        """Replay match wins over terminal status.

        Given: the loser sees a terminal post-race row that carries
            their key (the winner's cancel ran to terminal under the
            shared key),
        When: the reclassifier reloads,
        Then: the matching key short-circuits BEFORE the terminal
            check, so the caller gets a replay-success row carrying
            ``status='cancelled'`` instead of an
            :class:`PlanAlreadyTerminalError`.
        """
        plan_pre = _make_plan(status="active")
        plan_terminal = _make_plan(status="cancelled", cancel_idempotency_key="loser-key")
        repo = _build_repo(plan=plan_pre, claim_outcome="replay", claim_plan=plan_terminal)
        result = await PlansCancelService.cancel_by_plan_public_id(
            plan_public_id="plan-1",
            idempotency_key="loser-key",
            principal=_make_principal(),
            repo=repo,
            tracker=_make_tracker(),
            caps_enforcer=_admit_enforcer(),
        )
        assert result["status"] == "cancelled"
        assert result["cancel_idempotency_key"] == "loser-key"

    @pytest.mark.asyncio
    async def test_race_loser_plan_disappeared_falls_through_to_concurrent_change(
        self,
    ) -> None:
        """post-reload returns None → reclassifier returns silently.

        Outer ``_claim_cancel_transition`` raises
        :class:`PlanConcurrentChangeError`. Covers the
        ``latest is None`` branch in :meth:`_reclassify_race_loser`.
        """
        plan_pre = _make_plan(status="active")
        repo = _build_repo(
            plan=plan_pre,
            claim_raises=IntegrityError("stmt", {}, Exception("partial unique")),
        )
        repo.get_execution_plan.side_effect = [plan_pre, None]
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        admitting_enforcer = _admit_enforcer()
        with pytest.raises(PlanConcurrentChangeError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="loser-key",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=admitting_enforcer,
            )

    @pytest.mark.asyncio
    async def test_integrity_error_reload_matching_key_returns_replay(self) -> None:
        """Reclassifier: IntegrityError + matching key on reload → replay.

        Cross-plan key reuse can fail the partial-unique index. If
        the post-reload row coincidentally carries the caller's key
        (e.g., the caller's earlier successful claim against this
        plan persisted before a cross-plan loser-pair raced), the
        reclassifier returns the row as replay-success and the caller
        skips the cancel emit.
        """
        plan_pre = _make_plan(status="active")
        plan_post = _make_plan(status="cancel_requested", cancel_idempotency_key="loser-key")
        repo = _build_repo(
            plan=plan_pre,
            claim_raises=IntegrityError(
                "stmt",
                {},
                _real_sqlite_cancel_key_violation(),
            ),
        )
        repo.get_execution_plan.side_effect = [plan_pre, plan_post]
        result = await PlansCancelService.cancel_by_plan_public_id(
            plan_public_id="plan-1",
            idempotency_key="loser-key",
            principal=_make_principal(),
            repo=repo,
            tracker=_make_tracker(),
            caps_enforcer=_admit_enforcer(),
        )
        assert result["public_id"] == plan_pre["public_id"]
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_integrity_error_reload_different_key_returns_mismatch(self) -> None:
        """Reclassifier: IntegrityError + different existing key → mismatch."""
        plan_pre = _make_plan(status="active", cancel_idempotency_key=None)
        plan_post = _make_plan(status="cancel_requested", cancel_idempotency_key="winner-key")
        repo = _build_repo(
            plan=plan_pre,
            claim_raises=IntegrityError(
                "stmt", {}, Exception("UNIQUE constraint failed: column unrelated")
            ),
        )
        repo.get_execution_plan.side_effect = [plan_pre, plan_post]
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        admitting_enforcer = _admit_enforcer()
        with pytest.raises(PlanCancelIdempotencyKeyMismatchError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="loser-key",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=admitting_enforcer,
            )

    @pytest.mark.asyncio
    async def test_integrity_error_reload_terminal_returns_terminal(self) -> None:
        """Reclassifier: IntegrityError + terminal post-reload → AlreadyTerminal."""
        plan_pre = _make_plan(status="active")
        plan_terminal = _make_plan(status="cancelled", cancel_idempotency_key=None)
        repo = _build_repo(
            plan=plan_pre,
            claim_raises=IntegrityError("stmt", {}, Exception("UNIQUE constraint failed: other")),
        )
        repo.get_execution_plan.side_effect = [plan_pre, plan_terminal]
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        admitting_enforcer = _admit_enforcer()
        with pytest.raises(PlanAlreadyTerminalError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="loser-key",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=admitting_enforcer,
            )

    @pytest.mark.asyncio
    async def test_integrity_error_reload_in_progress_returns_in_progress(self) -> None:
        """Reclassifier: IntegrityError + cancel_requested-no-key → InProgress."""
        plan_pre = _make_plan(status="active")
        plan_in_progress = _make_plan(status="cancel_requested", cancel_idempotency_key=None)
        repo = _build_repo(
            plan=plan_pre,
            claim_raises=IntegrityError("stmt", {}, Exception("UNIQUE constraint failed: other")),
        )
        repo.get_execution_plan.side_effect = [plan_pre, plan_in_progress]
        caller_principal = _make_principal()
        sequence_tracker = _make_tracker()
        admitting_enforcer = _admit_enforcer()
        with pytest.raises(PlanCancelInProgressError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="loser-key",
                principal=caller_principal,
                repo=repo,
                tracker=sequence_tracker,
                caps_enforcer=admitting_enforcer,
            )


class _PgUniqueError(Exception):
    """Driver error exposing only SQLSTATE ``23505``, like a bare adapter error."""

    pgcode = "23505"


class _PsycopgDiag:
    """psycopg-style diagnostics naming the cancel index."""

    constraint_name = "uq_ep_active_cancel_idempotency_key"


class _PsycopgUniqueError(_PgUniqueError):
    """psycopg-style unique violation carrying ``diag.constraint_name``."""

    diag = _PsycopgDiag()


class _Psycopg3UniqueError(Exception):
    """psycopg 3-style unique violation: ``sqlstate`` only, plus ``diag``."""

    sqlstate = "23505"
    diag = _PsycopgDiag()


def _asyncpg_adapter_error(constraint_name: str) -> BaseException:
    """Build SQLAlchemy 2.1's asyncpg adapter error around a real asyncpg error.

    Args:
        constraint_name: Constraint reported by asyncpg.

    Returns:
        Adapter ``IntegrityError`` whose ``orig`` is the asyncpg exception.
    """
    driver = UniqueViolationError("duplicate key value violates unique constraint")
    driver.constraint_name = constraint_name
    adapter = AsyncAdapt_asyncpg_dbapi.IntegrityError("duplicate key", driver)
    assert getattr(adapter, "constraint_name", None) is None
    return adapter


class TestIsCancelIdempotencyKeyUniqueViolation:
    """Coverage for the unique-violation classifier helper.

    Drives the driver-specific shapes that
    :meth:`PlansCancelService._reclassify_race_loser` consults to
    decide whether an :class:`IntegrityError` is the partial-unique
    cancel-idempotency-key violation rather than an unrelated
    constraint failure.
    """

    def test_returns_false_when_orig_is_none(self) -> None:
        """Lock the no-orig branch.

        Given: an IntegrityError without a driver-side ``orig`` payload,
        When: the classifier inspects it,
        Then: returns ``False`` so cross-plan inference does NOT fire.
        """
        exc = IntegrityError("stmt", {}, None)
        assert _is_cancel_idempotency_key_unique_violation(exc) is False

    @pytest.mark.parametrize(
        ("orig", "expected"),
        [
            (_asyncpg_adapter_error("uq_ep_active_cancel_idempotency_key"), True),
            (_asyncpg_adapter_error("uq_ep_idempotency_key"), False),
            (_PsycopgUniqueError("duplicate key"), True),
            (_Psycopg3UniqueError("duplicate key"), True),
            (
                _PgUniqueError(
                    "duplicate key value violates unique constraint "
                    '"uq_ep_active_cancel_idempotency_key"'
                ),
                True,
            ),
            (
                _PgUniqueError(
                    "duplicate key value violates unique constraint "
                    '"uq_ep_active_cancel_idempotency_key_v2"'
                ),
                False,
            ),
            (
                Exception(
                    "duplicate key value violates unique constraint "
                    '"uq_ep_active_cancel_idempotency_key"'
                ),
                False,
            ),
            (Exception("FOREIGN KEY constraint failed"), False),
        ],
    )
    def test_postgres_shapes(self, orig: BaseException, expected: bool) -> None:
        """Only a 23505 violation of the cancel index matches on PostgreSQL.

        Given: the SQLAlchemy 2.1 asyncpg adapter error (constraint on
            ``orig.orig``), a psycopg ``diag`` error, a message-only
            23505 error, or an error without SQLSTATE,
        When: the classifier inspects it,
        Then: only the cancel index, named exactly, is a match. The
            adapter case proves the constraint is read through the
            adapter layer rather than the old substring fallback.
        """
        exc = IntegrityError("stmt", {}, orig)
        assert _is_cancel_idempotency_key_unique_violation(exc) is expected

    def test_matches_real_sqlite_violation_of_the_cancel_index(self) -> None:
        """Lock the SQLite branch with the message the real driver produces.

        Given: a real SQLite partial unique index shaped like production,
        When: a duplicate active cancel key is inserted,
        Then: the classifier recognises the driver error.
        """
        exc = IntegrityError("stmt", {}, _real_sqlite_cancel_key_violation())
        assert _is_cancel_idempotency_key_unique_violation(exc) is True

    def test_returns_false_when_sqlite_unique_on_unrelated_column(self) -> None:
        """Lock the SQLite-conservative branch.

        SQLite ``sqlite_errorcode=2067`` for a different column does
        NOT trigger cross-plan inference, so callers can retry rather
        than receive a permanent ``idempotency_key_conflict``.
        """

        class _SqliteOrigError(Exception):
            sqlite_errorcode = 2067

        exc = IntegrityError(
            "stmt",
            {},
            _SqliteOrigError("UNIQUE constraint failed: trade_commands.client_order_id"),
        )
        assert _is_cancel_idempotency_key_unique_violation(exc) is False


class TestStrandedCancelRetry:
    """Immediate re-emission when a ``cancel_requested`` plan lacks a pending cancel command."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("stored_key", "retry_key"),
        [("key-1", "key-1"), ("key-1", None), (None, None), (None, "key-2")],
    )
    async def test_protective_retry_emits_missing_cancel_immediately(
        self, stored_key: str | None, retry_key: str | None
    ) -> None:
        """Re-emit the missing protective cancel on same-key or keyless retry.

        Given: A live Kraken protective plan stranded in ``cancel_requested``
            with no pending cancel command.
        When: The caller retries cancellation with the same key, no key, or a
            key after a keyless claim, and then calls once more after emission.
        Then: The retry inserts the cancel command immediately and returns the
            plan; once a pending cancel exists, no duplicate is inserted.
        """
        plan = _make_plan(status="cancel_requested", cancel_idempotency_key=stored_key)
        plan["plan_type"] = "bracket"
        plan["params"] = {
            "child_client_order_ids": ["replacement-1"],
            "native_instrument": "BTC-USD",
        }
        repo = _build_repo(plan=plan, exchange_order_id="exo-rep-1")
        repo.has_pending_cancel_command = AsyncMock(side_effect=[False, False, True])
        repo.get_active_create_command_by_client_order_id = AsyncMock(return_value=None)
        repo.get_order_lifecycle_events = AsyncMock(return_value=[])

        repaired = await PlansCancelService.cancel_by_plan_public_id(
            plan_public_id="plan-1",
            idempotency_key=retry_key,
            principal=_make_principal(),
            repo=repo,
            tracker=_make_tracker(),
            caps_enforcer=_admit_enforcer(),
        )
        assert repaired == plan
        repo.insert_trade_command.assert_awaited_once()
        cmd = repo.insert_trade_command.await_args.args[0]
        assert cmd["client_order_id"] == "replacement-1"
        assert cmd["exchange_order_id"] == "exo-rep-1"

        if stored_key is not None and stored_key == retry_key:
            replay = await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key=retry_key,
                principal=_make_principal(),
                repo=repo,
                tracker=_make_tracker(),
                caps_enforcer=_admit_enforcer(),
            )
            assert replay == plan
            repo.insert_trade_command.assert_awaited_once()
        else:
            with pytest.raises(PlanCancelInProgressError):
                await PlansCancelService.cancel_by_plan_public_id(
                    plan_public_id="plan-1",
                    idempotency_key=retry_key,
                    principal=_make_principal(),
                    repo=repo,
                    tracker=_make_tracker(),
                    caps_enforcer=_admit_enforcer(),
                )
            repo.insert_trade_command.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_stranded_cancel_without_target_keeps_existing_behavior(self) -> None:
        """Do not emit when the plan lacks a cancellable child target.

        Given: A ``cancel_requested`` protective plan missing ``native_instrument``.
        When: Retried with the same key and then without a key.
        Then: Same-key replay returns the plan without emitting and keyless
            retry raises :class:`PlanCancelInProgressError`.
        """
        plan = _make_plan(
            status="cancel_requested",
            cancel_idempotency_key="key-1",
            native_instrument=None,
        )
        plan["plan_type"] = "trailing_stop"
        repo = _build_repo(plan=plan)
        repo.has_pending_cancel_command = AsyncMock(return_value=False)

        replayed = await PlansCancelService.cancel_by_plan_public_id(
            plan_public_id="plan-1",
            idempotency_key="key-1",
            principal=_make_principal(),
            repo=repo,
            tracker=_make_tracker(),
            caps_enforcer=_admit_enforcer(),
        )
        assert replayed == plan
        repo.has_pending_cancel_command.assert_not_awaited()
        repo.insert_trade_command.assert_not_awaited()

        with pytest.raises(PlanCancelInProgressError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key=None,
                principal=_make_principal(),
                repo=repo,
                tracker=_make_tracker(),
                caps_enforcer=_admit_enforcer(),
            )

    @pytest.mark.asyncio
    async def test_standard_stranded_plan_retry_emits_and_surfaces_emit_errors(self) -> None:
        """Re-emit a missing cancel for a non-protective plan stuck in ``cancel_requested``.

        Given: A ``manual_once`` plan stuck in ``cancel_requested`` with no
            pending cancel command.
        When: Retried once while insert fails and then again after the fault clears.
        Then: The failed retry raises :class:`PlanCancelEmitError`, and the
            following retry inserts the cancel command immediately.
        """
        plan = _make_plan(status="cancel_requested", cancel_idempotency_key="key-1")
        failure = RuntimeError("transient db error")
        repo = _build_repo(plan=plan, exchange_order_id="exo-1")
        repo.has_pending_cancel_command = AsyncMock(return_value=False)
        repo.insert_trade_command = AsyncMock(side_effect=[failure, (1, "cmd-cancel-2")])

        with pytest.raises(PlanCancelEmitError) as raised:
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="key-1",
                principal=_make_principal(),
                repo=repo,
                tracker=_make_tracker(),
                caps_enforcer=_admit_enforcer(),
            )
        assert raised.value.__cause__ is failure

        repaired = await PlansCancelService.cancel_by_plan_public_id(
            plan_public_id="plan-1",
            idempotency_key="key-1",
            principal=_make_principal(),
            repo=repo,
            tracker=_make_tracker(),
            caps_enforcer=_admit_enforcer(),
        )
        assert repaired == plan
        assert repo.insert_trade_command.await_count == 2

    @pytest.mark.asyncio
    async def test_stranded_retry_respects_cancel_caps(self) -> None:
        """Keep the cancel rate-limit guard active when re-emitting a stranded cancel.

        Given: A stranded protective plan and a caps enforcer rejecting cancels.
        When: The caller retries cancellation with the same key.
        Then: :class:`CapsViolationError` propagates and no command is inserted.
        """
        plan = _make_plan(status="cancel_requested", cancel_idempotency_key="key-1")
        plan["plan_type"] = "bracket"
        repo = _build_repo(plan=plan)
        repo.has_pending_cancel_command = AsyncMock(return_value=False)

        with pytest.raises(CapsViolationError):
            await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id="plan-1",
                idempotency_key="key-1",
                principal=_make_principal(),
                repo=repo,
                tracker=_make_tracker(),
                caps_enforcer=_reject_enforcer(),
            )
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_real_sqlite_protective_cancel_retry_emits_once_after_insert_fault(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """End-to-end SQLite proof that retrying a failed protective cancel emits at once.

        Given: A real SQLite repository holding an active live Kraken bracket
            plan whose first cancel fails while inserting the cancel command.
        When: The fault clears and the caller retries with the same key twice.
        Then: The first retry persists exactly one cancel command immediately
            and the second retry is an idempotent no-op without duplicating it.
        """
        repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'cancel_retry.db'}")
        await repo.create_all()
        try:
            now = datetime.now(UTC)
            wallet_id = str(uuid7())
            instrument_id = str(uuid7())
            plan_row: ExecutionPlanInsertRow = {
                "plan_type": "bracket",
                "created_by_user_id": "user-1",
                "created_via": "api",
                "instrument_public_id": instrument_id,
                "exchange": "kraken",
                "mode": "live",
                "shard_key": f"kraken:BTC-USD:live:{wallet_id[:8]}",
                "wallet_public_id": wallet_id,
                "operator_public_id": "op-1",
                "total_quantity": 0.5,
                "side": "sell",
                "params": {
                    "child_client_order_id": "child-stop-1",
                    "native_instrument": "BTC-USD",
                    "order_type": "stop",
                },
                "status": "active",
                "created_at": now,
                "session_id": str(uuid7()),
                "sequence_id": 1,
                "timestamp": now,
            }
            _plan_id, plan_public_id = await repo.insert_execution_plan(plan_row)
            principal = _make_principal(role=UserRole.ADMIN)
            tracker = _make_tracker()

            real_insert = repo.insert_plan_cancel_command_if_absent
            fault = AsyncMock(side_effect=RuntimeError("db hiccup"))
            monkeypatch.setattr(repo, "insert_plan_cancel_command_if_absent", fault)

            with pytest.raises(PlanCancelEmitError):
                await PlansCancelService.cancel_by_plan_public_id(
                    plan_public_id=plan_public_id,
                    idempotency_key="retry-key-1",
                    principal=principal,
                    repo=repo,
                    tracker=tracker,
                    caps_enforcer=_admit_enforcer(),
                )

            assert not await repo.has_pending_cancel_command(
                "child-stop-1", as_of=datetime.now(UTC)
            )

            monkeypatch.setattr(repo, "insert_plan_cancel_command_if_absent", real_insert)
            repaired = await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id=plan_public_id,
                idempotency_key="retry-key-1",
                principal=principal,
                repo=repo,
                tracker=tracker,
                caps_enforcer=_admit_enforcer(),
            )
            assert repaired["status"] == "cancel_requested"
            assert await repo.has_pending_cancel_command("child-stop-1", as_of=datetime.now(UTC))

            replayed = await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id=plan_public_id,
                idempotency_key="retry-key-1",
                principal=principal,
                repo=repo,
                tracker=tracker,
                caps_enforcer=_admit_enforcer(),
            )
            assert replayed["status"] == "cancel_requested"

            async with repo.session() as session:
                cancels = list(
                    await session.scalars(
                        select(TradeCommand).where(
                            TradeCommand.client_order_id == "child-stop-1",
                            TradeCommand.command_type == "cancel",
                        )
                    )
                )
            assert len(cancels) == 1
            assert cancels[0].status == "awaiting_target"
        finally:
            await repo.engine.dispose()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("second_key", ["race-key-1", None])
    async def test_concurrent_retry_waiting_on_guard_emits_single_cancel(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, second_key: str | None
    ) -> None:
        """Re-check inside the user's guard so two simultaneous callers emit once.

        Given: Caller A holds the user's caps lock, has moved a live protective
            plan to ``cancel_requested``, and has not inserted the cancel command yet.
        When: Caller B reads ``cancel_requested`` and no pending cancel, waits for
            the caps lock while Caller A inserts the cancel command, and then
            enters the lock.
        Then: Caller B sees the fresh pending cancel inside the lock, persists no
            second cancel command, and returns the plan (same key) or raises
            :class:`PlanCancelInProgressError` (keyless).
        """
        repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'cancel_race.db'}")
        await repo.create_all()
        try:
            now = datetime.now(UTC)
            wallet_id = str(uuid7())
            instrument_id = str(uuid7())
            plan_row: ExecutionPlanInsertRow = {
                "plan_type": "bracket",
                "created_by_user_id": "user-1",
                "created_via": "api",
                "instrument_public_id": instrument_id,
                "exchange": "kraken",
                "mode": "live",
                "shard_key": f"kraken:BTC-USD:live:{wallet_id[:8]}",
                "wallet_public_id": wallet_id,
                "operator_public_id": "op-1",
                "total_quantity": 0.5,
                "side": "sell",
                "params": {
                    "child_client_order_id": "child-race-1",
                    "native_instrument": "BTC-USD",
                    "order_type": "stop",
                },
                "status": "active",
                "created_at": now,
                "session_id": str(uuid7()),
                "sequence_id": 1,
                "timestamp": now,
            }
            _plan_id, plan_public_id = await repo.insert_execution_plan(plan_row)
            principal = _make_principal(role=UserRole.ADMIN)
            user_lock = asyncio.Lock()
            claimed_ready = asyncio.Event()
            caller_b_waiting = asyncio.Event()

            @asynccontextmanager
            async def _locked_guard(submission: TradeCommandSubmission) -> AsyncIterator[None]:
                del submission
                if user_lock.locked():
                    caller_b_waiting.set()
                async with user_lock:
                    yield None

            enforcer = MagicMock(spec=TradingCapsEnforcer)
            enforcer.guard = _locked_guard

            real_insert = repo.insert_plan_cancel_command_if_absent

            async def _delayed_first_insert(
                *, plan_public_id: str, row: Any, require_live_halt_clear: bool = False
            ) -> tuple[bool, Any]:
                claimed_ready.set()
                await caller_b_waiting.wait()
                return await real_insert(
                    plan_public_id=plan_public_id,
                    row=row,
                    require_live_halt_clear=require_live_halt_clear,
                )

            monkeypatch.setattr(repo, "insert_plan_cancel_command_if_absent", _delayed_first_insert)

            task_a = asyncio.create_task(
                PlansCancelService.cancel_by_plan_public_id(
                    plan_public_id=plan_public_id,
                    idempotency_key="race-key-1",
                    principal=principal,
                    repo=repo,
                    tracker=_make_tracker(),
                    caps_enforcer=enforcer,
                )
            )
            await claimed_ready.wait()
            task_b = asyncio.create_task(
                PlansCancelService.cancel_by_plan_public_id(
                    plan_public_id=plan_public_id,
                    idempotency_key=second_key,
                    principal=principal,
                    repo=repo,
                    tracker=_make_tracker(),
                    caps_enforcer=enforcer,
                )
            )
            result_a = await task_a
            assert result_a["status"] == "cancel_requested"

            if second_key == "race-key-1":
                result_b = await task_b
                assert result_b["status"] == "cancel_requested"
            else:
                with pytest.raises(PlanCancelInProgressError):
                    await task_b

            async with repo.session() as session:
                cancels = list(
                    await session.scalars(
                        select(TradeCommand).where(
                            TradeCommand.client_order_id == "child-race-1",
                            TradeCommand.command_type == "cancel",
                        )
                    )
                )
            assert len(cancels) == 1
        finally:
            await repo.engine.dispose()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("reloaded_status", "retry_key", "expected_error"),
        [
            ("cancelled", "key-1", None),
            (None, "key-1", None),
            ("cancelled", None, PlanAlreadyTerminalError),
            ("active", None, PlanConcurrentChangeError),
            (None, None, PlanConcurrentChangeError),
        ],
    )
    async def test_post_guard_plan_transition_skips_duplicate_emit(
        self,
        reloaded_status: str | None,
        retry_key: str | None,
        expected_error: type[Exception] | None,
    ) -> None:
        """Handle a plan that moved out of ``cancel_requested`` while waiting on the guard.

        Given: A stranded ``cancel_requested`` plan whose reloaded revision inside
            the guard is terminal, active, or absent.
        When: A same-key replay or keyless retry finishes waiting for the guard.
        Then: No cancel command is inserted; replays return the latest row and
            non-replays raise the matching terminal or concurrent-change error.
        """
        initial = _make_plan(status="cancel_requested", cancel_idempotency_key="key-1")
        initial["plan_type"] = "bracket"
        reloaded = None if reloaded_status is None else {**initial, "status": reloaded_status}
        repo = _build_repo(plan=initial)
        repo.get_execution_plan = AsyncMock(side_effect=[initial, reloaded])
        repo.has_pending_cancel_command = AsyncMock(return_value=False)

        call = PlansCancelService.cancel_by_plan_public_id(
            plan_public_id="plan-1",
            idempotency_key=retry_key,
            principal=_make_principal(),
            repo=repo,
            tracker=_make_tracker(),
            caps_enforcer=_admit_enforcer(),
        )
        if expected_error is None:
            result = await call
            assert result == (reloaded if reloaded is not None else initial)
        else:
            with pytest.raises(expected_error):
                await call
        repo.insert_trade_command.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("user2_wins", [True, False])
    async def test_two_users_with_separate_enforcers_store_single_cancel(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, user2_wins: bool
    ) -> None:
        """Atomic plan-locked insert prevents duplicate cancels across users and enforcers.

        Given: User 1 claims ``cancel_requested`` on a live protective plan and
            pauses before inserting the cancel command while User 2 (different
            principal and separate caps enforcer) retries without a key.
        When: Either User 2 or User 1 reaches ``insert_plan_cancel_command_if_absent``
            first and the other runs second.
        Then: Exactly one cancel command is persisted; when User 1 wins first,
            User 2 raises :class:`PlanCancelInProgressError`.
        """
        repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'two_users.db'}")
        await repo.create_all()
        try:
            now = datetime.now(UTC)
            wallet_id = str(uuid7())
            plan_row: ExecutionPlanInsertRow = {
                "plan_type": "bracket",
                "created_by_user_id": "user-1",
                "created_via": "api",
                "instrument_public_id": str(uuid7()),
                "exchange": "kraken",
                "mode": "live",
                "shard_key": f"kraken:BTC-USD:live:{wallet_id[:8]}",
                "wallet_public_id": wallet_id,
                "operator_public_id": "op-1",
                "total_quantity": 0.5,
                "side": "sell",
                "params": {
                    "child_client_order_id": "child-two-users",
                    "native_instrument": "BTC-USD",
                    "order_type": "stop",
                },
                "status": "active",
                "created_at": now,
                "session_id": str(uuid7()),
                "sequence_id": 1,
                "timestamp": now,
            }
            _pid, plan_public_id = await repo.insert_execution_plan(plan_row)
            user1 = _make_principal(role=UserRole.ADMIN)
            user2 = AuthPrincipal(
                user_public_id="user-2",
                username="user-2",
                role=UserRole.ADMIN,
                operator_public_ids=["op-1"],
            )

            real_insert = repo.insert_plan_cancel_command_if_absent
            user1_paused = asyncio.Event()
            release_user1 = asyncio.Event()
            user2_entered = asyncio.Event()
            release_user2 = asyncio.Event()

            async def _coordinated_insert(
                *, plan_public_id: str, row: Any, require_live_halt_clear: bool = False
            ) -> tuple[bool, Any]:
                if row["user_public_id"] == user1.user_public_id:
                    user1_paused.set()
                    await release_user1.wait()
                else:
                    user2_entered.set()
                    if not user2_wins:
                        await release_user2.wait()
                return await real_insert(
                    plan_public_id=plan_public_id,
                    row=row,
                    require_live_halt_clear=require_live_halt_clear,
                )

            monkeypatch.setattr(repo, "insert_plan_cancel_command_if_absent", _coordinated_insert)

            task1 = asyncio.create_task(
                PlansCancelService.cancel_by_plan_public_id(
                    plan_public_id=plan_public_id,
                    idempotency_key="u1-key",
                    principal=user1,
                    repo=repo,
                    tracker=_make_tracker(),
                    caps_enforcer=_admit_enforcer(),
                )
            )
            await user1_paused.wait()
            task2 = asyncio.create_task(
                PlansCancelService.cancel_by_plan_public_id(
                    plan_public_id=plan_public_id,
                    idempotency_key=None,
                    principal=user2,
                    repo=repo,
                    tracker=_make_tracker(),
                    caps_enforcer=_admit_enforcer(),
                )
            )
            await user2_entered.wait()
            if user2_wins:
                res2 = await task2
                assert res2["status"] == "cancel_requested"
                release_user1.set()
                res1 = await task1
                assert res1["status"] == "cancel_requested"
            else:
                release_user1.set()
                res1 = await task1
                assert res1["status"] == "cancel_requested"
                release_user2.set()
                with pytest.raises(PlanCancelInProgressError):
                    await task2

            async with repo.session() as session:
                cancels = list(
                    await session.scalars(
                        select(TradeCommand).where(
                            TradeCommand.client_order_id == "child-two-users",
                            TradeCommand.command_type == "cancel",
                        )
                    )
                )
            assert len(cancels) == 1
        finally:
            await repo.engine.dispose()

    @pytest.mark.asyncio
    async def test_atomic_plan_cancel_insert_handles_non_protective_missing_and_terminal_plans(
        self, tmp_path: Path
    ) -> None:
        """Verify atomic insert on paper plans, missing plans, and terminal plans.

        Given: A paper ``manual_once`` plan in ``cancel_requested`` status, a
            missing plan id, and a terminal ``cancelled`` plan.
        When: Calling ``insert_plan_cancel_command_if_absent`` and stranded
            retries against them.
        Then: Paper plans insert once and dedup the second call; missing and
            terminal plans insert nothing and surface accurate outcomes.
        """
        repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'paper_atomic.db'}")
        await repo.create_all()
        try:
            now = datetime.now(UTC)
            wallet_id = str(uuid7())
            plan_row: ExecutionPlanInsertRow = {
                "plan_type": "manual_once",
                "created_by_user_id": "user-1",
                "created_via": "api",
                "instrument_public_id": str(uuid7()),
                "exchange": "paper",
                "mode": "paper",
                "shard_key": f"paper:BTC-USD:paper:{wallet_id[:8]}",
                "wallet_public_id": wallet_id,
                "operator_public_id": "op-1",
                "total_quantity": 0.5,
                "side": "buy",
                "params": {
                    "child_client_order_id": "paper-child-1",
                    "native_instrument": "BTC-USD",
                    "order_type": "limit",
                },
                "status": "cancel_requested",
                "cancel_idempotency_key": "paper-key",
                "created_at": now,
                "session_id": str(uuid7()),
                "sequence_id": 1,
                "timestamp": now,
            }
            _pid, plan_public_id = await repo.insert_execution_plan(plan_row)
            principal = _make_principal(role=UserRole.ADMIN)

            first = await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id=plan_public_id,
                idempotency_key="paper-key",
                principal=principal,
                repo=repo,
                tracker=_make_tracker(),
                caps_enforcer=_admit_enforcer(),
            )
            assert first["status"] == "cancel_requested"

            cmd = _make_cancel_row_for_test(plan_public_id, wallet_id, "paper-child-1", now)
            inserted_dup, locked = await repo.insert_plan_cancel_command_if_absent(
                plan_public_id=plan_public_id, row=cmd
            )
            assert not inserted_dup
            assert locked is not None and locked["status"] == "cancel_requested"

            inserted_missing, missing_plan = await repo.insert_plan_cancel_command_if_absent(
                plan_public_id="no-such-plan", row=cmd
            )
            assert not inserted_missing and missing_plan is None

            await repo.update_execution_plan_status(
                public_id=plan_public_id,
                new_status="cancelled",
                bus_time=now + timedelta(seconds=1),
                session_id=str(uuid7()),
                sequence_id=2,
                completed_at=now + timedelta(seconds=1),
            )
            inserted_term, term_plan = await repo.insert_plan_cancel_command_if_absent(
                plan_public_id=plan_public_id,
                row=_make_cancel_row_for_test(plan_public_id, wallet_id, "paper-child-2", now),
            )
            assert not inserted_term
            assert term_plan is not None and term_plan["status"] == "cancelled"
        finally:
            await repo.engine.dispose()

    @pytest.mark.asyncio
    async def test_ended_child_skips_reemit_after_failed_cancel_and_live_child_reemits_once(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Stop re-emitting once the child ended with venue evidence; re-emit once if still live.

        Given: Two ``cancel_requested`` live protective plans whose initial
            cancel commands ended ``failed`` — one whose child create command
            already ``filled`` with a durable ``VenueEvent``, and one whose
            child is still ``accepted``.
        When: Replaying cancel three times with the same key (and retrying once
            without a key), plus exercising a raising lookup and post-guard end.
        Then: The ended child inserts zero new cancels (even with a rejecting
            caps enforcer); the live child inserts exactly one new cancel across
            all three replays; a raising lookup preserves re-emission.
        """
        repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'ended_child.db'}")
        await repo.create_all()
        try:
            now = datetime.now(UTC)
            wallet_id = str(uuid7())
            principal = _make_principal(role=UserRole.ADMIN)

            ended_plan = await _seed_plan_with_failed_cancel(
                repo, wallet_id, ("cid-ended", "filled", "k-end", True), now
            )
            for _ in range(3):
                replayed = await PlansCancelService.cancel_by_plan_public_id(
                    plan_public_id=ended_plan,
                    idempotency_key="k-end",
                    principal=principal,
                    repo=repo,
                    tracker=_make_tracker(),
                    caps_enforcer=_reject_enforcer(),
                )
                assert replayed["status"] == "cancel_requested"
            with pytest.raises(PlanCancelInProgressError):
                await PlansCancelService.cancel_by_plan_public_id(
                    plan_public_id=ended_plan,
                    idempotency_key=None,
                    principal=principal,
                    repo=repo,
                    tracker=_make_tracker(),
                    caps_enforcer=_reject_enforcer(),
                )
            async with repo.session() as session:
                ended_cancels = list(
                    await session.scalars(
                        select(TradeCommand).where(
                            TradeCommand.client_order_id == "cid-ended",
                            TradeCommand.command_type == "cancel",
                        )
                    )
                )
            assert len(ended_cancels) == 1

            live_plan = await _seed_plan_with_failed_cancel(
                repo, wallet_id, ("cid-live", "accepted", "k-live", False), now
            )
            for _ in range(3):
                res = await PlansCancelService.cancel_by_plan_public_id(
                    plan_public_id=live_plan,
                    idempotency_key="k-live",
                    principal=principal,
                    repo=repo,
                    tracker=_make_tracker(),
                    caps_enforcer=_admit_enforcer(),
                )
                assert res["status"] == "cancel_requested"
            async with repo.session() as session:
                live_cancels = list(
                    await session.scalars(
                        select(TradeCommand).where(
                            TradeCommand.client_order_id == "cid-live",
                            TradeCommand.command_type == "cancel",
                        )
                    )
                )
            assert len(live_cancels) == 2

            err_plan = await _seed_plan_with_failed_cancel(
                repo, wallet_id, ("cid-err", "accepted", "k-err", False), now
            )
            from snapper.application.plans import cancel_service as cancel_service_mod

            monkeypatch.setattr(
                cancel_service_mod,
                "target_end_time",
                AsyncMock(side_effect=RuntimeError("lookup failed")),
            )
            res_err = await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id=err_plan,
                idempotency_key="k-err",
                principal=principal,
                repo=repo,
                tracker=_make_tracker(),
                caps_enforcer=_admit_enforcer(),
            )
            assert res_err["status"] == "cancel_requested"
            assert await repo.has_pending_cancel_command("cid-err", as_of=datetime.now(UTC))

            @asynccontextmanager
            async def _plan_guard(submission: TradeCommandSubmission) -> AsyncIterator[Any]:
                del submission
                yield MagicMock(submitted_notional_usd=None, executable_quantity=None)

            plan_enforcer = MagicMock(spec=TradingCapsEnforcer)
            plan_enforcer.guard = _plan_guard
            with (
                patch(
                    "snapper.application.plans.service.get_settings",
                    return_value=MagicMock(),
                ),
                patch(
                    "snapper.application.plans.service.get_repository",
                    return_value=repo,
                ),
            ):
                service = PlanExecutorService(caps_enforcer=plan_enforcer)
            err_plan_row = await repo.get_execution_plan(err_plan, as_of=datetime.now(UTC))
            assert err_plan_row is not None
            await service._emit_trade_command(
                _make_cancel_row_for_test(err_plan, wallet_id, "cid-err", now),
                plan=err_plan_row,
                dedup_under_plan_lock=True,
            )
            async with repo.session() as session:
                err_cancels = list(
                    await session.scalars(
                        select(TradeCommand).where(
                            TradeCommand.client_order_id == "cid-err",
                            TradeCommand.command_type == "cancel",
                        )
                    )
                )
            assert len(err_cancels) == 2
        finally:
            await repo.engine.dispose()

    @pytest.mark.asyncio
    async def test_post_guard_child_end_and_locked_plan_transition_skip_insert(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Cover child ending during guard wait and plan leaving cancel_requested before lock.

        Given: A stranded plan whose child ends while waiting for the guard, and
            another whose DB row moves to ``cancelled`` before the atomic lock.
        When: Retrying cancellation with the same key and without a key.
        Then: Zero new cancel commands are persisted and status changes resolve cleanly.
        """
        repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'post_guard_end.db'}")
        await repo.create_all()
        try:
            now = datetime.now(UTC)
            wallet_id = str(uuid7())
            _pid, plan_pid = await repo.insert_execution_plan(
                {
                    "plan_type": "bracket",
                    "created_by_user_id": "user-1",
                    "created_via": "api",
                    "instrument_public_id": str(uuid7()),
                    "exchange": "kraken",
                    "mode": "live",
                    "shard_key": f"kraken:BTC-USD:live:{wallet_id[:8]}",
                    "wallet_public_id": wallet_id,
                    "operator_public_id": "op-1",
                    "total_quantity": 0.5,
                    "side": "sell",
                    "params": {
                        "child_client_order_id": "cid-mid-guard",
                        "native_instrument": "BTC-USD",
                        "order_type": "stop",
                    },
                    "status": "cancel_requested",
                    "cancel_idempotency_key": "k-mid",
                    "created_at": now,
                    "session_id": str(uuid7()),
                    "sequence_id": 1,
                    "timestamp": now,
                }
            )
            principal = _make_principal(role=UserRole.ADMIN)
            monkeypatch.setattr(
                cancel_service,
                "_stranded_cancel_target_ended",
                AsyncMock(side_effect=[False, True]),
            )
            res = await PlansCancelService.cancel_by_plan_public_id(
                plan_public_id=plan_pid,
                idempotency_key="k-mid",
                principal=principal,
                repo=repo,
                tracker=_make_tracker(),
                caps_enforcer=_admit_enforcer(),
            )
            assert res["status"] == "cancel_requested"
            assert not await repo.has_pending_cancel_command(
                "cid-mid-guard", as_of=datetime.now(UTC)
            )

            monkeypatch.setattr(
                cancel_service,
                "_stranded_cancel_target_ended",
                AsyncMock(return_value=False),
            )
            monkeypatch.setattr(
                repo,
                "insert_plan_cancel_command_if_absent",
                AsyncMock(
                    return_value=(
                        False,
                        _make_plan(status="cancelled", cancel_idempotency_key="k-mid"),
                    )
                ),
            )
            with pytest.raises(PlanAlreadyTerminalError):
                await PlansCancelService.cancel_by_plan_public_id(
                    plan_public_id=plan_pid,
                    idempotency_key=None,
                    principal=principal,
                    repo=repo,
                    tracker=_make_tracker(),
                    caps_enforcer=_admit_enforcer(),
                )
        finally:
            await repo.engine.dispose()


def _make_cancel_row_for_test(
    plan_public_id: str, wallet_id: str, client_order_id: str, now: datetime
) -> Any:
    """Build a minimal cancel ``TradeCommandInsertRow`` for atomic-insert tests."""
    return {
        "command_type": "cancel",
        "shard_key": f"paper:BTC-USD:paper:{wallet_id[:8]}",
        "exchange": "paper",
        "instrument": "BTC-USD",
        "mode": "paper",
        "strategy_id": "manual",
        "client_order_id": client_order_id,
        "venue_client_id": client_order_id,
        "side": "buy",
        "order_type": "limit",
        "quantity": 0.5,
        "price": None,
        "leverage": None,
        "reduce_only": False,
        "status": TradeCommandStatusEnum.CREATED,
        "created_at": now,
        "correlation_id": plan_public_id,
        "session_id": str(uuid7()),
        "sequence_id": 10,
        "timestamp": now,
        "wallet_public_id": wallet_id,
        "operator_public_id": "op-1",
        "user_public_id": "user-1",
        "plan_public_id": plan_public_id,
        "exchange_order_id": None,
        "source_surface": "mcp",
    }


async def _seed_plan_with_failed_cancel(
    repo: SQLAlchemyRepository,
    wallet_id: str,
    spec: tuple[str, str, str, bool],
    now: datetime,
) -> str:
    """Seed a cancel_requested protective plan with one failed cancel and optional venue end."""
    child_cid, create_status, key, add_venue_end = spec
    shard_key = f"kraken:BTC-USD:live:{wallet_id[:8]}"
    _pid, plan_pid = await repo.insert_execution_plan(
        {
            "plan_type": "bracket",
            "created_by_user_id": "user-1",
            "created_via": "api",
            "instrument_public_id": str(uuid7()),
            "exchange": "kraken",
            "mode": "live",
            "shard_key": shard_key,
            "wallet_public_id": wallet_id,
            "operator_public_id": "op-1",
            "total_quantity": 0.5,
            "side": "sell",
            "params": {
                "child_client_order_id": child_cid,
                "native_instrument": "BTC-USD",
                "order_type": "stop",
            },
            "status": "cancel_requested",
            "cancel_idempotency_key": key,
            "created_at": now,
            "session_id": str(uuid7()),
            "sequence_id": 1,
            "timestamp": now,
        }
    )
    async with repo.session() as session:
        session.add(
            TradeCommand(
                command_type="create",
                shard_key=shard_key,
                exchange="kraken",
                instrument="BTC-USD",
                mode="live",
                strategy_id="bracket",
                client_order_id=child_cid,
                venue_client_id=child_cid,
                side="sell",
                order_type="stop",
                quantity=0.5,
                status=create_status,
                created_at=now,
                correlation_id=plan_pid,
                session_id=str(uuid7()),
                sequence_id=2,
                timestamp=now,
                wallet_public_id=wallet_id,
                operator_public_id="op-1",
                user_public_id="user-1",
                plan_public_id=plan_pid,
            )
        )
        session.add(
            TradeCommand(
                command_type="cancel",
                shard_key=shard_key,
                exchange="kraken",
                instrument="BTC-USD",
                mode="live",
                strategy_id="manual",
                client_order_id=child_cid,
                venue_client_id=child_cid,
                side="sell",
                order_type="stop",
                quantity=0.5,
                status="failed",
                created_at=now,
                correlation_id=plan_pid,
                session_id=str(uuid7()),
                sequence_id=3,
                timestamp=now,
                wallet_public_id=wallet_id,
                operator_public_id="op-1",
                user_public_id="user-1",
                plan_public_id=plan_pid,
            )
        )
        await session.commit()
    if add_venue_end:
        venue_event: VenueEventInsertRow = {
            "event_type": "fill_observed",
            "shard_key": shard_key,
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "received_at": now + timedelta(seconds=1),
            "session_id": str(uuid7()),
            "sequence_id": 4,
            "timestamp": now + timedelta(seconds=1),
            "client_order_id": child_cid,
            "venue_client_id": child_cid,
            "exchange_order_id": "ex-ended-1",
            "wallet_public_id": wallet_id,
        }
        await repo.insert_venue_event(venue_event)
    return plan_pid
