"""Visibility filtering for built-in open-source strategies (#1314).

Registry discovery always imports bundled strategies alongside mounted
``STRATEGY_EXTRA_PACKAGES`` modules so deletion of ``process_*`` rows would
not hide them. This module filters list endpoints instead, while leaving
starting, stopping, trading, and settings untouched:

- A strategy is built-in when its pre-wrapper class module is
  ``snapper.strategies`` or starts with ``snapper.strategies.``.
- Mounted strategies (e.g. ``strategies.*``) and unknown origins are always
  shown.
- Built-in strategies that are enabled, running, or have open live exposure
  (or whose exposure cannot be verified as empty) are always shown.
"""

import asyncio
from collections.abc import Mapping
from collections.abc import Sequence
from typing import Final

from loguru import logger

from snapper.application.process_manager.config_resolver import read_current_process_configs
from snapper.application.process_manager.models import ProcessConfigModel
from snapper.application.process_manager.models import ProcessRegistryEntry
from snapper.application.process_manager.strategy_guard import READ_TIMEOUT_SECONDS
from snapper.application.process_manager.strategy_guard import read_exposure
from snapper.application.process_manager.strategy_guard import read_live_configs
from snapper.core.json_types import JsonObject
from snapper.core.types import ProcessRoleEnum
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.strategies.base import BaseStrategy

STRATEGIES_SHOW_BUILTIN_KEY: Final[str] = "strategies_show_builtin"
STRATEGIES_SHOW_BUILTIN_CATEGORY: Final[str] = "strategies"
STRATEGIES_SHOW_BUILTIN_DESCRIPTION: Final[str] = (
    "Show bundled open-source strategies in strategy lists and pickers."
)
_BUILTIN_STRATEGY_PREFIX: Final[str] = "snapper.strategies."
_WRAPPER_MODULE: Final[str] = "snapper.strategies.process_wrapper"
_VISIBILITY_EXPOSURE_BUDGET_S: Final[float] = 2.0
_FALSE_TOKENS: Final[frozenset[str]] = frozenset({"false", "0"})
_TRUE_TOKENS: Final[frozenset[str]] = frozenset({"true", "1"})


def parse_strategies_show_builtin(raw: object) -> bool:
    """Parse the ``strategies_show_builtin`` setting, failing open to True.

    Args:
        raw: Stored setting value (bool, string, or missing).

    Returns:
        ``False`` only for explicit false values; ``True`` otherwise.
    """
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, str):
        return raw.strip().lower() not in _FALSE_TOKENS
    return True


def validate_strategies_show_builtin_setting(raw: str) -> str:
    """Validate and canonicalize a ``strategies_show_builtin`` setting value.

    Args:
        raw: Raw string passed to the settings endpoint.

    Returns:
        Canonical lowercase ``"true"`` or ``"false"``.

    Raises:
        ValueError: When the value is not a boolean token.
    """
    normalized = raw.strip().lower()
    if normalized in _TRUE_TOKENS:
        return "true"
    if normalized in _FALSE_TOKENS:
        return "false"
    raise ValueError("strategies_show_builtin must be 'true' or 'false'")


def is_builtin_source_module(module: str | None) -> bool:
    """Return True when a concrete class module belongs to bundled ``snapper.strategies``.

    Excludes ``snapper.strategies.process_wrapper`` because an unresolved
    dynamic wrapper does not prove the wrapped strategy originated in the
    built-in package.

    Args:
        module: Original Python module recorded before process wrapping.

    Returns:
        ``True`` for concrete ``snapper.strategies`` modules; ``False`` otherwise.
    """
    if not module or module == _WRAPPER_MODULE:
        return False
    return module == "snapper.strategies" or module.startswith(_BUILTIN_STRATEGY_PREFIX)


def is_builtin_registry_entry(entry: ProcessRegistryEntry) -> bool:
    """Return True when a registry entry is a bundled strategy template.

    Args:
        entry: Process registry entry.

    Returns:
        ``True`` for strategy-role entries originating in ``snapper.strategies``.
    """
    if entry.role is not ProcessRoleEnum.STRATEGY:
        return False
    module = entry.source_module or entry.class_ref.__module__
    return is_builtin_source_module(module)


def resolve_strategy_class_key(
    tags: tuple[str, ...],
    strategy_classes: Mapping[str, type[BaseStrategy]],
) -> str | None:
    """Recover the exact StrategyFactory key from a strategy process's tags.

    Treats ambiguous case-folded collisions as unknown (``None``) so visibility
    filtering never misclassifies a mounted strategy as built-in.

    Args:
        tags: The process config tags.
        strategy_classes: Registered strategy class mapping.

    Returns:
        The unique registered strategy_class key, or None when missing or ambiguous.
    """
    matches_by_lower: dict[str, list[str]] = {}
    for key in strategy_classes:
        matches_by_lower.setdefault(key.casefold(), []).append(key)
    for tag in tags:
        candidates = matches_by_lower.get(tag.casefold())
        if not candidates:
            continue
        return candidates[0] if len(candidates) == 1 else None
    return None


def is_builtin_strategy_config(
    config: ProcessConfigModel,
    registry: Mapping[str, ProcessRegistryEntry],
    strategy_classes: Mapping[str, type[BaseStrategy]],
) -> bool:
    """Determine whether a configured process is a bundled strategy.

    Mirrors ``import_process_class`` resolution order: exact ``name`` lookup
    before ``template`` lookup, then unambiguous case-folded tag lookup
    against ``StrategyFactory.STRATEGY_CLASSES``. Unknown or ambiguous origins
    return ``False`` so they are never hidden accidentally.

    Args:
        config: Configured process row.
        registry: Registered process entries.
        strategy_classes: Registered strategy classes.

    Returns:
        ``True`` when the process originates in ``snapper.strategies``.
    """
    if config.role is not ProcessRoleEnum.STRATEGY:
        return False
    if config.name in registry:
        return is_builtin_registry_entry(registry[config.name])
    if config.template is not None and config.template in registry:
        return is_builtin_registry_entry(registry[config.template])
    class_key = resolve_strategy_class_key(config.tags, strategy_classes)
    if class_key is None:
        return False
    return is_builtin_source_module(strategy_classes[class_key].__module__)


def read_strategies_show_builtin(settings_service: object | None) -> bool:
    """Read ``strategies_show_builtin`` from the settings service if attached.

    Args:
        settings_service: Optional settings service from ``app.state``.

    Returns:
        Whether built-in strategies should be shown (defaults to ``True``).
    """
    if settings_service is None:
        return True
    getter = getattr(settings_service, "get_setting", None)
    if not callable(getter):
        return True
    raw = getter(STRATEGIES_SHOW_BUILTIN_KEY)
    return parse_strategies_show_builtin(raw)


async def load_stored_process_configs_for_visibility(
    repository: Repository | None,
) -> Mapping[str, JsonObject] | None:
    """Load persisted raw process configs when checking open live exposure.

    Args:
        repository: Repository backing process config and exposure reads.

    Returns:
        Stored configs mapping, or ``None`` when unavailable.
    """
    if not isinstance(repository, SQLAlchemyRepository):
        return None
    try:
        async with asyncio.timeout(READ_TIMEOUT_SECONDS):
            return await read_current_process_configs(repository)
    except Exception as exc:
        logger.warning("Cannot read process configs for strategy visibility: {!r}", exc)
        return None


async def strategy_has_open_exposure(
    repository: Repository | None,
    name: str,
    stored_configs: Mapping[str, JsonObject] | None,
) -> bool:
    """Return True when a strategy has open live exposure or status is unknown.

    Paper strategies return ``False``. Live strategies check holdings and
    working orders via ``read_exposure`` and fail safe to ``True`` on error
    so a strategy holding a position is never hidden.

    Args:
        repository: Repository backing exposure reads.
        name: Configured process name.
        stored_configs: Preloaded raw process configs from the DB.

    Returns:
        ``True`` if the strategy must remain visible for safety.
    """
    if not isinstance(repository, SQLAlchemyRepository) or stored_configs is None:
        return True
    raw = stored_configs.get(name)
    if raw is None:
        return True
    try:
        async with asyncio.timeout(READ_TIMEOUT_SECONDS):
            live_configs = await read_live_configs(repository, name, raw)
            if not live_configs:
                return False
            exposure = await read_exposure(repository, name, live_configs)
            return exposure.problem is not None
    except Exception as exc:
        logger.warning("Cannot verify exposure for hidden strategy '{}': {!r}", name, exc)
        return True


def is_hidden_candidate(
    config: ProcessConfigModel,
    *,
    running: bool,
    show_builtin: bool,
    registry: Mapping[str, ProcessRegistryEntry],
    strategy_classes: Mapping[str, type[BaseStrategy]],
) -> bool:
    """Return True when a configured strategy is eligible to be hidden.

    Args:
        config: Configured process row.
        running: Effective local or remote running state.
        show_builtin: Current ``strategies_show_builtin`` setting value.
        registry: Registered process entries.
        strategy_classes: Registered strategy classes.

    Returns:
        ``True`` only for disabled, stopped, built-in strategies when hidden.
    """
    if show_builtin or config.enabled or running:
        return False
    return is_builtin_strategy_config(config, registry, strategy_classes)


async def find_hidden_strategy_names(
    items: Sequence[tuple[ProcessConfigModel, bool]],
    *,
    show_builtin: bool,
    registry: Mapping[str, ProcessRegistryEntry],
    strategy_classes: Mapping[str, type[BaseStrategy]],
    repository: Repository | None,
) -> set[str]:
    """Compute exact names of configured strategies currently hidden by policy.

    Skips DB reads completely when ``show_builtin`` is ``True`` or no idle
    built-in strategy exists. Enforces one shared timeout budget across all
    exposure checks; if it expires, unchecked strategies stay visible.

    Args:
        items: Pairs of ``(ProcessConfigModel, effective_running)``.
        show_builtin: Current ``strategies_show_builtin`` setting value.
        registry: Registered process entries.
        strategy_classes: Registered strategy classes.
        repository: Repository for open-exposure safety checks when needed.

    Returns:
        Set of process names that should be hidden when ``include_hidden=False``.
    """
    candidates = [
        config.name
        for config, running in items
        if is_hidden_candidate(
            config,
            running=running,
            show_builtin=show_builtin,
            registry=registry,
            strategy_classes=strategy_classes,
        )
    ]
    if not candidates:
        return set()
    hidden: set[str] = set()
    try:
        async with asyncio.timeout(_VISIBILITY_EXPOSURE_BUDGET_S):
            stored = await load_stored_process_configs_for_visibility(repository)
            for name in candidates:
                if not await strategy_has_open_exposure(repository, name, stored):
                    hidden.add(name)
    except TimeoutError:
        logger.warning(
            "Strategy visibility exposure budget ({}s) exceeded; keeping remaining strategies visible",
            _VISIBILITY_EXPOSURE_BUDGET_S,
        )
    return hidden


def find_hidden_template_names(
    registry: Mapping[str, ProcessRegistryEntry],
    *,
    show_builtin: bool,
) -> list[str]:
    """Return sorted names of registered built-in strategy templates when hidden.

    Args:
        registry: Registered process entries.
        show_builtin: Current ``strategies_show_builtin`` setting value.

    Returns:
        Sorted list of hidden built-in template names.
    """
    if show_builtin:
        return []
    return sorted(name for name, entry in registry.items() if is_builtin_registry_entry(entry))
