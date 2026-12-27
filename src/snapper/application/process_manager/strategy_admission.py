"""Validate ownership of live strategy shards from persisted process configs."""

import math
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from typing import Final
from typing import cast
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.exc import NoResultFound
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.process_manager.config_resolver import load_current_process_configs
from snapper.application.process_manager.config_resolver import read_current_process_configs
from snapper.application.process_manager.process_parameters import StrategyProcessParameters
from snapper.application.process_manager.strategy_scope import StrategyProcessClassification
from snapper.application.process_manager.strategy_scope import StrategyScopeError
from snapper.application.process_manager.strategy_scope import classify_strategy_process
from snapper.application.process_manager.strategy_scope import (
    enforce_classified_strategy_scope_complete,
)
from snapper.application.process_manager.strategy_scope import strategy_registry_name
from snapper.core.json_types import JsonObject
from snapper.core.strategy_order_cap import CloseInventoryOwner
from snapper.core.strategy_order_cap import LiveStrategyOrderPolicy
from snapper.core.strategy_order_cap import resolve_configured_order_base_qty
from snapper.core.strategy_order_cap import validate_strategy_order_cap
from snapper.core.types import ExchangeEnum
from snapper.data.models import Instrument
from snapper.data.models import Signal
from snapper.data.models import Symbol
from snapper.data.repository import Repository
from snapper.data.repository import where_open_version
from snapper.data.strategy_inventory import StrategyInventoryScope
from snapper.data.strategy_inventory import load_open_owned_quantity
from snapper.messaging.schemas.data import SignalData

OWNED_INVENTORY_DUST: Final[Decimal] = Decimal("0.00000001")
_ONESHOT_ROUNDTRIP_REGISTRY: Final[str] = "oneshot_roundtrip"
_LABEL_PREFIX: Final[str] = "label:"


@dataclass(frozen=True)
class LiveStrategyScope:
    """A live strategy's validated parameters and resolved wallet identity."""

    process_name: str
    parameters: StrategyProcessParameters
    wallet: UUID


def classify_process_config(name: str, config: JsonObject) -> StrategyProcessClassification:
    """Classify a persisted process with its original role and parameters.

    Args:
        name: Persisted process name.
        config: Stored process configuration.

    Returns:
        Strategy classification and any parameters subject to scope enforcement.
    """
    return classify_strategy_process(
        raw_role=config.get("role"),
        class_path=config["class"],
        raw_parameters=config.get("parameters", {}),
        registry_name=strategy_registry_name(name, config.get("template")),
    )


def live_strategy_parameters(
    classification: StrategyProcessClassification,
) -> StrategyProcessParameters | None:
    """Validate live strategy parameters and any supplied paper cap.

    Args:
        classification: Classification of the persisted strategy configuration.

    Returns:
        Validated parameters when the configuration is for a live strategy.
    """
    parameters = classification.parameters
    if parameters is None:
        return None
    try:
        if parameters.get("exchange", ExchangeEnum.PAPER) == ExchangeEnum.PAPER:
            validate_strategy_order_cap(ExchangeEnum.PAPER, parameters.get("max_order_base_qty"))
            nested_params = parameters.get("params")
            resolve_configured_order_base_qty(
                parameters.get("order_base_qty"),
                nested_params if isinstance(nested_params, Mapping) else None,
                parameters.get("max_order_base_qty"),
            )
            return None
        return StrategyProcessParameters.model_validate(parameters)
    except ValueError as exc:
        raise StrategyScopeError(str(exc)) from exc


async def _resolve_live_scope(
    repository: Repository,
    name: str,
    classification: StrategyProcessClassification,
    operators: list[str] | None = None,
) -> LiveStrategyScope:
    """Resolve live strategy labels, defaults, grants and output coverage."""
    scope = await enforce_classified_strategy_scope_complete(
        repository,
        classification=classification,
        principal_operator_public_ids=operators,
        allow_admin_lookup_without_operator=False,
        allow_unscoped_paper=False,
        require_operator_for_explicit_wallet=True,
    )
    parameters = StrategyProcessParameters.model_validate(scope.parameters)
    return LiveStrategyScope(name, parameters, UUID(scope.wallet_public_id))


async def _live_shard_contender(
    repository: Repository,
    name: str,
    config: JsonObject,
    exchange: str,
    outputs: set[str],
) -> LiveStrategyScope | None:
    """Resolve an enabled strategy that may own one of the requested outputs."""
    if not config.get("enabled"):
        return None
    classification = classify_process_config(name, config)
    parameters = classification.parameters
    if parameters is None or parameters.get("exchange") != exchange:
        return None
    configured_outputs = parameters.get("outputs")
    if isinstance(configured_outputs, list) and not any(
        isinstance(output, str) and output in outputs for output in configured_outputs
    ):
        return None
    return await _resolve_live_scope(repository, name, classification)


async def _ensure_exclusive_outputs(
    repository: Repository,
    owner: LiveStrategyScope,
    current: dict[str, JsonObject],
) -> None:
    """Refuse an enabled live strategy with a competing wallet output."""
    parameters = owner.parameters
    outputs = set(parameters.outputs)
    for name, config in current.items():
        if name == owner.process_name:
            continue
        contender = await _live_shard_contender(
            repository, name, config, parameters.exchange, outputs
        )
        if contender is not None and contender.wallet == owner.wallet:
            raise StrategyScopeError(f"Live strategy outputs overlap enabled process '{name}'")


async def _resolve_inventory_wallet_id(
    repository: Repository,
    raw_wallet: object,
    now: datetime,
) -> str | None:
    """Resolve a live wallet reference (UUID or ``label:``) to canonical UUID text."""
    if not isinstance(raw_wallet, str):
        return None
    cleaned = raw_wallet.strip()
    if not cleaned:
        return None
    if cleaned.startswith(_LABEL_PREFIX):
        label = cleaned.removeprefix(_LABEL_PREFIX).strip()
        wallets = await repository.list_active_wallets(now)
        matches = [
            wallet["public_id"]
            for wallet in wallets
            if wallet["label"] == label and not wallet["is_paper"]
        ]
        return str(UUID(matches[0])) if len(matches) == 1 else None
    try:
        return str(UUID(cleaned))
    except ValueError:
        return None


def _strategy_inventory_identity(params: Mapping[str, object]) -> tuple[str | None, str | None]:
    """Return ``(ai_review_strategy_public_id, strategy_name)`` for inventory ownership."""
    nested = params.get("params")
    raw_ai_id = nested.get("ai_review_strategy_public_id") if isinstance(nested, Mapping) else None
    if isinstance(raw_ai_id, str) and raw_ai_id.strip():
        return raw_ai_id.strip(), None
    raw_name = params.get("name")
    if isinstance(raw_name, str) and raw_name.strip():
        return None, raw_name.strip()
    return None, None


async def live_inventory_scopes(
    repository: Repository,
    name: str,
    config: JsonObject,
    now: datetime,
) -> set[StrategyInventoryScope]:
    """Build live strategy inventory ownership scopes for one process configuration.

    Args:
        repository: Repository used to resolve a wallet label.
        name: Persisted process name.
        config: Stored process configuration.
        now: Read horizon for the wallet list.

    Returns:
        One scope per output, empty for paper, core and unresolvable configurations.
    """
    classification = classify_process_config(name, config)
    params = classification.parameters
    if params is None or params.get("exchange", ExchangeEnum.PAPER) == ExchangeEnum.PAPER:
        return set()
    exchange = params.get("exchange")
    outputs = params.get("outputs")
    if not isinstance(exchange, str) or not isinstance(outputs, list):
        return set()
    ai_strategy_id, strategy_name = _strategy_inventory_identity(params)
    wallet_id = await _resolve_inventory_wallet_id(repository, params.get("wallet_public_id"), now)
    if wallet_id is None or (ai_strategy_id is None and strategy_name is None):
        return set()
    return {
        StrategyInventoryScope(
            strategy_public_id=ai_strategy_id,
            wallet_public_id=wallet_id,
            exchange=exchange,
            instrument=instrument,
            strategy_name=strategy_name,
        )
        for instrument in outputs
        if isinstance(instrument, str) and instrument
    }


async def _refuse_orphaning_owned_inventory(
    repository: Repository,
    session: AsyncSession,
    name: str,
    previous: JsonObject | None,
    candidate: JsonObject,
) -> None:
    """Refuse renaming or retargeting a live strategy while it owns open inventory."""
    if previous is None:
        return
    now = datetime.now(UTC)
    previous_scopes = await live_inventory_scopes(repository, name, previous, now)
    if not previous_scopes:
        return
    candidate_scopes = await live_inventory_scopes(repository, name, candidate, now)
    orphaned = sorted(
        previous_scopes - candidate_scopes,
        key=lambda scope: (scope.exchange, scope.instrument, scope.wallet_public_id),
    )
    for scope in orphaned:
        try:
            owned = await load_open_owned_quantity(session, scope, now)
        except NoResultFound:
            continue
        if owned > OWNED_INVENTORY_DUST:
            identity = scope.strategy_name or scope.strategy_public_id
            raise StrategyScopeError(
                f"Cannot rename or retarget live strategy '{identity}' "
                f"while it still owns {owned} {scope.instrument}"
            )


async def _require_stored_live_opening_signal(
    repository: Repository,
    signal: SignalData,
    parameters: StrategyProcessParameters,
    registry_name: str,
) -> None:
    """Require a matching persisted Signal row before admitting a live non-AI opening."""
    if (
        signal.strength <= 0
        or signal.ai_review_public_id is not None
        or registry_name == _ONESHOT_ROUNDTRIP_REGISTRY
    ):
        return
    async with repository.session() as session:
        row = (
            await session.execute(
                select(Signal.side, Signal.strength)
                .join(Instrument, Instrument.public_id == Signal.instrument_public_id)
                .join(Symbol, Symbol.public_id == Instrument.symbol_public_id)
                .where(
                    where_open_version(Signal),
                    where_open_version(Instrument),
                    where_open_version(Symbol),
                    Signal.public_id == signal.public_id,
                    Signal.wallet_public_id == parameters.wallet_public_id,
                    Signal.strategy_name == parameters.name,
                    Signal.operator_public_id == parameters.operator_public_id,
                    Instrument.exchange == signal.exchange,
                    Symbol.native_symbol == signal.instrument,
                )
                .limit(1)
            )
        ).one_or_none()
    if (
        row is None
        or row[0] != signal.side
        or not math.isclose(row[1], signal.strength, rel_tol=0.0, abs_tol=0.0)
    ):
        raise StrategyScopeError("Live opening signal is missing a matching stored signal record")


async def validate_process_config_write(
    repository: Repository,
    session: AsyncSession,
    name: str,
    config: JsonObject,
    *,
    previous: JsonObject | None = None,
) -> None:
    """Require a valid cap and check enabled shard ownership under the write fence.

    Args:
        repository: Repository used to resolve wallet and grant scope.
        session: Transaction reserved for the process configuration write.
        name: Process name of the candidate version.
        config: Candidate configuration to validate before writing it.
        previous: Prior persisted version of this process config, if any.
    """
    classification = classify_process_config(name, config)
    candidate_live = live_strategy_parameters(classification)
    await _refuse_orphaning_owned_inventory(repository, session, name, previous, config)
    if candidate_live is None or not config.get("enabled"):
        return
    current = await load_current_process_configs(session)
    owner = await _resolve_live_scope(repository, name, classification)
    await _ensure_exclusive_outputs(repository, owner, current)


async def resolve_live_strategy_start(
    repository: Repository,
    name: str,
    operators: list[str] | None = None,
) -> JsonObject:
    """Reload the enabled strategy and recheck all of its outputs before launch.

    Args:
        repository: Repository holding the current configs and scopes.
        name: Process name to launch.
        operators: Allowed operator identities for an authenticated caller, when present.

    Returns:
        Constructor parameters with resolved scope references.
    """
    current = await read_current_process_configs(repository)
    config = current.get(name)
    if config is None or not config.get("enabled"):
        raise StrategyScopeError(f"Enable live strategy '{name}' before starting it")
    classification = classify_process_config(name, config)
    if live_strategy_parameters(classification) is None:
        raise StrategyScopeError(f"Process '{name}' is no longer a live strategy")
    owner = await _resolve_live_scope(repository, name, classification, operators)
    await _ensure_exclusive_outputs(repository, owner, current)
    return cast(JsonObject, owner.parameters.model_dump(exclude_unset=True))


async def resolve_live_signal_policy(
    repository: Repository, signal: SignalData
) -> LiveStrategyOrderPolicy:
    """Resolve exactly one enabled owner for a live signal's full shard identity.

    Args:
        repository: Repository holding the current configs and scopes.
        signal: Routed live strategy signal.

    Returns:
        The configured strategy identity and its exact order quantity cap.
    """
    current = await read_current_process_configs(repository)
    wallet = UUID(signal.wallet_public_id)
    owners: list[tuple[LiveStrategyScope, str]] = []
    for name, config in current.items():
        contender = await _live_shard_contender(
            repository, name, config, signal.exchange, {signal.instrument}
        )
        if contender is not None and contender.wallet == wallet:
            owners.append((contender, strategy_registry_name(name, config.get("template"))))
    if len(owners) != 1:
        raise StrategyScopeError(f"Expected one live shard owner, found {len(owners)}")
    scope, registry_name = owners[0]
    parameters = scope.parameters
    if (parameters.name, parameters.operator_public_id) != (
        signal.strategy_name,
        signal.operator_public_id,
    ):
        raise StrategyScopeError("Live signal does not match the strategy and operator")
    cap = parameters.max_order_base_qty
    if cap is None:
        raise StrategyScopeError("max_order_base_qty must be configured for a live strategy")
    await _require_stored_live_opening_signal(repository, signal, parameters, registry_name)
    order_qty = resolve_configured_order_base_qty(parameters.order_base_qty, parameters.params, cap)
    close_inventory_owner = None
    if signal.max_close_base_qty is not None and signal.exchange == ExchangeEnum.KRAKEN:
        strategy_id, signal_owner = _strategy_inventory_identity(parameters.model_dump())
        if strategy_id is None and "ai_review_strategy_public_id" in (parameters.params or {}):
            raise StrategyScopeError("Missing reviewed inventory owner")
        close_inventory_owner = CloseInventoryOwner(strategy_id, signal_owner)
    return LiveStrategyOrderPolicy(
        parameters.name,
        parameters.wallet_public_id,
        parameters.operator_public_id,
        Decimal(str(cap)),
        registry_name,
        order_qty,
        close_inventory_owner=close_inventory_owner,
    )
