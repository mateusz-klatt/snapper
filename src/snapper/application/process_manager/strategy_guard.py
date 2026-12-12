"""Protect exits that exist only while the live strategy is running."""

import asyncio
import json
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from uuid import UUID

from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.process_manager.process_parameters import StrategyProcessParameters
from snapper.application.process_manager.registry import get_registered_processes
from snapper.application.process_manager.strategy_admission import classify_process_config
from snapper.application.process_manager.strategy_scope import resolve_classified_strategy_scope
from snapper.application.process_manager.strategy_scope import strategy_registry_name
from snapper.core.ids import is_uuid7
from snapper.core.json_types import JsonObject
from snapper.core.strategy_order_cap import resolve_configured_order_base_qty
from snapper.data.models import Control
from snapper.data.models import Setting
from snapper.data.repository import Repository
from snapper.data.strategy_inventory import DUST_FRACTION
from snapper.data.strategy_inventory import INVENTORY_CLOCK_SKEW
from snapper.data.strategy_inventory import READ_TIMEOUT_SECONDS
from snapper.data.strategy_inventory import StrategyInventoryScope
from snapper.data.strategy_inventory import load_open_owned_quantity
from snapper.data.strategy_inventory import load_working_strategy_orders
from snapper.messaging.infrastructure.publisher import SequenceTracker


class StrategyGuardError(ValueError):
    """Distinguish a known exposure from an incomplete read."""

    def __init__(self, code: str, reason: str) -> None:
        """Attach a machine-readable reason to the operator instruction."""
        self.code = code
        super().__init__(
            f"{reason}. Cancel working orders and close the position first, "
            "or explicitly set override_live_guard=true to leave it unprotected."
        )


@dataclass(frozen=True)
class StrategyChange:
    """One operator action against the pre-change process configuration."""

    name: str
    action: str
    operator: str
    override: bool


@dataclass(frozen=True)
class GuardedLot:
    """The runtime heartbeat name and durable identity of a single live lot."""

    name: str
    scope: StrategyInventoryScope
    lot: Decimal

    async def quantity(self, session: AsyncSession, now: datetime) -> Decimal:
        """Read ownership using the same clock tolerance as the running strategy.

        Args:
            session: Inventory read session.
            now: Time of the guard check.

        Returns:
            Exact remaining quantity.
        """
        return await load_open_owned_quantity(session, self.scope, now + INVENTORY_CLOCK_SKEW)

    @property
    def dust(self) -> Decimal:
        """Apply the running strategy's dust tolerance.

        Returns:
            Maximum ignorable quantity.
        """
        return self.lot * DUST_FRACTION


def guarded_parameters(name: str, config: JsonObject) -> JsonObject | None:
    """Select strategies that run live exits, including disabled clones.

    Args:
        name: Process key.
        config: Persisted configuration.

    Returns:
        Original parameters, excluding paper and never-scoped templates.
    """
    entry = get_registered_processes().get(strategy_registry_name(name, config.get("template")))
    if not getattr(entry.class_ref if entry else None, "EXITS_IN_PROCESS", False):
        return None
    params = config.get("parameters")
    if not isinstance(params, dict):
        return {}
    if params.get("exchange") == "paper":
        return None
    if (
        not config.get("enabled")
        and params.get("operator_public_id") == params.get("wallet_public_id") == ""
    ):
        return None
    return params


def _scope_key(config: JsonObject) -> tuple[object, ...]:
    """Include nested lot sizing and the identity that attributes reviewed buys."""
    raw = config.get("parameters")
    params = raw if isinstance(raw, dict) else {}
    nested = params.get("params")
    nested = nested if isinstance(nested, dict) else {}
    return (
        config.get("mode"),
        *(
            params.get(key)
            for key in (
                "operator_public_id",
                "wallet_public_id",
                "name",
                "exchange",
                "outputs",
                "order_base_qty",
                "mode",
            )
        ),
        nested.get("order_base_qty"),
        nested.get("ai_review_strategy_public_id"),
    )


async def resolve_guarded_lot(repo: Repository, name: str, config: JsonObject) -> GuardedLot:
    """Resolve the old wallet without requiring continuing permission to trade.

    Args:
        repo: Wallet and operator catalogue.
        name: Process key.
        config: Persisted configuration before the edit.

    Returns:
        The same wallet, instrument, lot and review identity used at launch.
    """
    classification = classify_process_config(name, config)
    scope = await resolve_classified_strategy_scope(
        repo,
        classification=classification,
        principal_operator_public_ids=None,
        allow_admin_lookup_without_operator=False,
        allow_unscoped_paper=False,
        require_operator_for_explicit_wallet=True,
    )
    params = StrategyProcessParameters.model_validate(scope.parameters)
    lot = resolve_configured_order_base_qty(
        params.order_base_qty, params.params, params.max_order_base_qty
    )
    strategy_id = (params.params or {}).get("ai_review_strategy_public_id")
    if lot is None or not isinstance(strategy_id, str) or not is_uuid7(strategy_id):
        raise ValueError("Missing or invalid lot or strategy identity")
    (instrument,) = params.outputs
    return GuardedLot(
        params.name,
        StrategyInventoryScope(
            strategy_id, str(UUID(scope.wallet_public_id)), params.exchange, instrument
        ),
        lot,
    )


async def guard_strategy_change(
    repo: Repository,
    session: AsyncSession,
    change: StrategyChange,
    setting: Setting,
    candidate: JsonObject | None = None,
) -> None:
    """Check the original lot and persist any override in the caller's transaction.

    Args:
        repo: Repository supplying a separate read transaction so even a failed
            inventory query cannot poison the override audit transaction.
        session: Fenced writer.
        change: Requested action and authenticated editor.
        setting: Original configuration version.
        candidate: Replacement configuration for a parameter edit.
    """
    config: JsonObject = json.loads(setting.value)
    params = guarded_parameters(change.name, config)
    if params is None or (candidate is not None and _scope_key(config) == _scope_key(candidate)):
        return
    now = datetime.now(UTC)
    evidence: JsonObject = {
        "operator": change.operator,
        "process": change.name,
        "action": change.action,
        "setting_id": setting.id,
        "wallet_public_id": params.get("wallet_public_id"),
        "outputs": params.get("outputs"),
        "exchange": params.get("exchange"),
        "name": params.get("name"),
        "owned": None,
        "working_orders": None,
    }
    try:
        async with asyncio.timeout(READ_TIMEOUT_SECONDS):
            lot = await resolve_guarded_lot(repo, change.name, config)
            evidence.update(
                wallet_public_id=lot.scope.wallet_public_id,
                instrument=lot.scope.instrument,
                strategy_public_id=lot.scope.strategy_public_id,
                lot=str(lot.lot),
            )
            async with repo.session() as read:
                orders = await load_working_strategy_orders(read, lot.scope, lot.name)
                evidence["working_orders"] = list(orders)
                owned = await lot.quantity(read, now)
                evidence["owned"] = str(owned)
    except Exception as exc:
        logger.exception("Cannot read live strategy ownership for {}", change.name)
        conflict = StrategyGuardError(
            "live_strategy_ownership_unavailable", "Live strategy ownership is unavailable"
        )
        evidence["error"] = type(exc).__name__
    else:
        if owned <= lot.dust and not orders:
            return
        conflict = StrategyGuardError(
            "live_strategy_exposed",
            f"{change.name} owns {owned} on {lot.scope.instrument} "
            f"and has {len(orders)} working orders",
        )
    if not change.override:
        raise conflict
    evidence["code"] = conflict.code
    tracker = SequenceTracker()
    session.add(
        Control(
            transport="rest",
            direction="inbound",
            message_type="live-strategy-override",
            outcome="ok",
            detail=change.action,
            payload=json.dumps(evidence, sort_keys=True),
            session_id=tracker.session_id,
            sequence_id=tracker.next_sequence("rest.control"),
            timestamp=now,
        )
    )
