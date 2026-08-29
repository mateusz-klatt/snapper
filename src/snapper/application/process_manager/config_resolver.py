"""Process configuration resolution and class import utilities.

Provides stateless functions for resolving process configuration
values (lifecycle, role, tags, parameters_schema) and building
ProcessConfigModel instances from parsed database settings.
"""

import importlib
import json
from collections.abc import Iterable
from typing import Any
from typing import cast

from loguru import logger
from sqlalchemy import select

from snapper.application.process_manager.executor_naming import is_executor_template
from snapper.application.process_manager.models import ProcessConfigModel
from snapper.application.process_manager.models import ProcessRegistryEntry
from snapper.application.process_manager.registry import get_registered_processes
from snapper.config.settings import AppSettings
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessMode
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRestartPolicyEnum
from snapper.core.types import ProcessRoleEnum
from snapper.data.models import Setting
from snapper.data.repository import get_repository
from snapper.data.repository import where_active_now

VALID_PROCESS_MODES: frozenset[str] = frozenset(m.value for m in ProcessModeEnum)
"""Valid process mode values matching the ProcessMode Literal."""

_INVALID_DISABLED_CLASS_PATH = "snapper.invalid.DisabledProcess"


def resolve_lifecycle(
    raw: Any,
    process_name: str,
) -> ProcessLifecycleEnum:
    """Resolve lifecycle value from config or metadata.

    Args:
        raw: Raw lifecycle value (enum, string, or None).
        process_name: Name used in warning messages.

    Returns:
        Resolved ProcessLifecycleEnum value.
    """
    if raw is None:
        return ProcessLifecycleEnum.LONG_RUNNING
    if isinstance(raw, ProcessLifecycleEnum):
        return raw
    try:
        return ProcessLifecycleEnum(str(raw))
    except ValueError:
        logger.warning(
            "Unknown lifecycle '{}' for process '{}', defaulting to long-running",
            raw,
            process_name,
        )
        return ProcessLifecycleEnum.LONG_RUNNING


def resolve_role(
    raw: Any,
    process_name: str,
) -> ProcessRoleEnum:
    """Resolve role value from config or metadata.

    Args:
        raw: Raw role value (enum, string, or None).
        process_name: Name used in warning messages.

    Returns:
        Resolved ProcessRoleEnum value.
    """
    if raw is None:
        return ProcessRoleEnum.CORE
    if isinstance(raw, ProcessRoleEnum):
        return raw
    try:
        return ProcessRoleEnum(str(raw))
    except ValueError:
        logger.warning(
            "Unknown role '{}' for process '{}', defaulting to core",
            raw,
            process_name,
        )
        return ProcessRoleEnum.CORE


def resolve_restart_policy(
    raw: Any,
    process_name: str,
) -> ProcessRestartPolicyEnum:
    """Resolve restart policy value from config or metadata.

    Args:
        raw: Raw restart policy value (enum, string, or None).
        process_name: Name used in warning messages.

    Returns:
        Resolved ProcessRestartPolicyEnum value.
    """
    if raw is None:
        return ProcessRestartPolicyEnum.ON_FAILURE
    if isinstance(raw, ProcessRestartPolicyEnum):
        return raw
    try:
        return ProcessRestartPolicyEnum(str(raw))
    except ValueError:
        logger.warning(
            "Unknown restart policy '{}' for process '{}', defaulting to on-failure",
            raw,
            process_name,
        )
        return ProcessRestartPolicyEnum.ON_FAILURE


def resolve_tags(raw: Any) -> tuple[str, ...]:
    """Resolve tags from config or metadata.

    Args:
        raw: Raw tags value (list, tuple, set, or other).

    Returns:
        Tuple of tag strings, empty tuple if not iterable.
    """
    if isinstance(raw, (list, tuple, set)):
        return tuple(str(tag) for tag in cast(Iterable[Any], raw))
    return ()


def resolve_mode(
    raw: Any,
    process_name: str,
) -> ProcessMode:
    """Resolve and validate process execution mode.

    Unlike lifecycle/role resolvers which fall back to defaults,
    this function raises ValueError for unknown mode values to prevent
    silent fallthrough to thread execution.

    Args:
        raw: Raw mode value from config or API.
        process_name: Process name for error messages.

    Returns:
        Validated ProcessMode value.

    Raises:
        ValueError: If mode is not a valid ProcessMode.
    """
    if raw is None:
        return ProcessModeEnum.THREAD
    mode_str = str(raw)
    if mode_str not in VALID_PROCESS_MODES:
        raise ValueError(
            f"Invalid mode '{mode_str}' for process '{process_name}'. "
            f"Valid modes: {sorted(VALID_PROCESS_MODES)}"
        )
    return cast(ProcessMode, mode_str)


def resolve_parameters_schema(
    config_dict: dict[str, Any],
    entry: ProcessRegistryEntry | None,
) -> dict[str, Any] | None:
    """Resolve parameters_schema from config or registry entry.

    Args:
        config_dict: Parsed config dictionary.
        entry: Registry entry, or None if not registered.

    Returns:
        Parameters schema dict or None.
    """
    schema = config_dict.get("parameters_schema")
    if schema is None and entry is not None:
        schema = entry.parameters_schema
    if schema is None or isinstance(schema, dict):
        return schema
    logger.warning("Invalid parameters_schema for process config; falling back to registry/default")
    if entry is not None and isinstance(entry.parameters_schema, dict):
        return entry.parameters_schema
    return None


def _build_registered_executor_template_config(
    process_name: str,
    config_dict: dict[str, Any],
    entry: ProcessRegistryEntry,
) -> ProcessConfigModel:
    """Project one executor template from trusted registry metadata."""
    template_mode = entry.mode
    raw_mode = config_dict.get("mode")
    if raw_mode is not None:
        try:
            template_mode = resolve_mode(raw_mode, process_name)
        except ValueError as exc:
            logger.warning(
                "Invalid mode for executor template '{}': {}; falling back to "
                "registry mode '{}'",
                process_name,
                exc,
                entry.mode,
            )
    note = config_dict.get("note")
    if note is not None and not isinstance(note, str):
        logger.warning(
            "Invalid note for process '{}'; omitting it from the runtime catalogue",
            process_name,
        )
        note = None
    return ProcessConfigModel(
        name=process_name,
        enabled=False,
        mode=template_mode,
        class_path=entry.class_path,
        method=entry.method,
        parameters=config_dict.get("parameters", {}),
        note=note,
        lifecycle=entry.lifecycle,
        role=entry.role,
        restart_policy=entry.restart_policy,
        tags=entry.tags,
        parameters_schema=resolve_parameters_schema(config_dict, entry),
        template=None,
        restart_nonce=config_dict.get("restart_nonce"),
    )


def _require_non_blank_process_string(
    process_name: str,
    field: str,
    value: object,
) -> str:
    """Return one required process string or raise a controlled type error."""
    if not isinstance(value, str) or not value.strip():
        raise TypeError(f"Process '{process_name}' {field} must be a non-blank string")
    return value


def build_process_config_from_dict(
    process_name: str,
    config_dict: dict[str, Any],
    entry: ProcessRegistryEntry | None,
) -> ProcessConfigModel:
    """Build ProcessConfigModel from parsed config dict and registry entry.

    Args:
        process_name: The process name.
        config_dict: Parsed JSON config dictionary.
        entry: Registry entry, or None if not registered.

    Returns:
        Fully resolved ProcessConfigModel.
    """
    if entry is not None and is_executor_template(process_name):
        return _build_registered_executor_template_config(
            process_name,
            config_dict,
            entry,
        )

    class_path = _require_non_blank_process_string(
        process_name,
        "class",
        config_dict["class"],
    )
    method = _require_non_blank_process_string(
        process_name,
        "method",
        config_dict.get("method", "start"),
    )
    enabled = config_dict.get("enabled", False)
    if not isinstance(enabled, bool):
        raise TypeError(f"Process '{process_name}' enabled must be a boolean")
    parameters = config_dict.get("parameters", {})
    if not isinstance(parameters, dict):
        raise TypeError(f"Process '{process_name}' parameters must be an object")
    note = config_dict.get("note")
    if note is not None and not isinstance(note, str):
        logger.warning(
            "Invalid note for process '{}'; omitting it from the runtime catalogue",
            process_name,
        )
        note = None
    lifecycle_raw = config_dict.get("lifecycle")
    if lifecycle_raw is None:
        lifecycle_raw = entry.lifecycle if entry else ProcessLifecycleEnum.LONG_RUNNING
    role_raw = config_dict.get("role")
    if role_raw is None:
        role_raw = entry.role if entry else ProcessRoleEnum.CORE
    tags_raw = config_dict.get("tags")
    if tags_raw is None:
        tags_raw = entry.tags if entry else ()
    restart_policy_raw = config_dict.get("restart_policy")
    if restart_policy_raw is None:
        restart_policy_raw = entry.restart_policy if entry else ProcessRestartPolicyEnum.ON_FAILURE
    return ProcessConfigModel(
        name=process_name,
        enabled=enabled,
        mode=resolve_mode(config_dict.get("mode", ProcessModeEnum.THREAD), process_name),
        class_path=class_path,
        method=method,
        parameters=parameters,
        note=note,
        lifecycle=resolve_lifecycle(lifecycle_raw, process_name),
        role=resolve_role(role_raw, process_name),
        restart_policy=resolve_restart_policy(restart_policy_raw, process_name),
        tags=resolve_tags(tags_raw),
        parameters_schema=resolve_parameters_schema(config_dict, entry),
        template=config_dict.get("template"),
        restart_nonce=config_dict.get("restart_nonce"),
    )


def _build_invalid_disabled_tombstone(
    process_name: str,
    config_dict: dict[str, Any],
    entry: ProcessRegistryEntry | None,
) -> ProcessConfigModel:
    """Keep an explicit disable actionable without weakening read scope.

    Each independently usable classification field is preserved. Otherwise a
    malformed disabled strategy could collapse to a synthetic CORE row and
    escape desk-scoped reads while reconcile was retaining it for stop
    convergence. Executable fields still receive safe fallbacks and the
    internal ``stop_only`` bit makes every launch boundary reject the model.
    """
    raw_mode = config_dict.get("mode")
    try:
        mode = resolve_mode(
            raw_mode if raw_mode is not None else entry.mode if entry is not None else None,
            process_name,
        )
    except ValueError:
        mode = entry.mode if entry is not None else ProcessModeEnum.THREAD
    raw_class_path = config_dict.get("class")
    class_path = (
        raw_class_path
        if isinstance(raw_class_path, str) and raw_class_path.strip()
        else entry.class_path if entry is not None else _INVALID_DISABLED_CLASS_PATH
    )
    raw_method = config_dict.get("method")
    method = (
        raw_method
        if isinstance(raw_method, str) and raw_method.strip()
        else entry.method if entry is not None else "start"
    )
    raw_parameters = config_dict.get("parameters")
    parameters = raw_parameters if isinstance(raw_parameters, dict) else {}
    raw_note = config_dict.get("note")
    note = raw_note if isinstance(raw_note, str) else None
    lifecycle_raw = config_dict.get("lifecycle")
    if lifecycle_raw is None:
        lifecycle_raw = entry.lifecycle if entry is not None else None
    role_raw = config_dict.get("role")
    if role_raw is None:
        role_raw = entry.role if entry is not None else None
    restart_policy_raw = config_dict.get("restart_policy")
    if restart_policy_raw is None:
        restart_policy_raw = entry.restart_policy if entry is not None else None
    tags_raw = config_dict.get("tags")
    if tags_raw is None:
        tags_raw = entry.tags if entry is not None else ()
    raw_template = config_dict.get("template")
    return ProcessConfigModel(
        name=process_name,
        enabled=False,
        mode=mode,
        class_path=class_path,
        method=method,
        parameters=parameters,
        note=note,
        lifecycle=resolve_lifecycle(lifecycle_raw, process_name),
        role=resolve_role(role_raw, process_name),
        restart_policy=resolve_restart_policy(restart_policy_raw, process_name),
        tags=resolve_tags(tags_raw),
        parameters_schema=resolve_parameters_schema(config_dict, entry),
        template=(raw_template if isinstance(raw_template, str) and raw_template.strip() else None),
        restart_nonce=(
            config_dict.get("restart_nonce")
            if isinstance(config_dict.get("restart_nonce"), str)
            else None
        ),
        stop_only=True,
    )


def resolve_process_config_setting(
    process_name: str,
    serialized_value: str,
    entry: ProcessRegistryEntry | None,
) -> ProcessConfigModel | None:
    """Resolve one serialized process Setting with fail-soft tombstone rules.

    Args:
        process_name: Setting key suffix after ``process_``.
        serialized_value: Exact persisted JSON value.
        entry: Matching registry metadata, when registered.

    Returns:
        A runnable config, a disabled stop-only tombstone, a normalized
        executor template, or None when an enabled row is malformed.
    """
    config_dict: dict[str, Any] | None = None
    try:
        decoded = json.loads(serialized_value)
        if not isinstance(decoded, dict):
            raise TypeError("top-level process configuration must be an object")
        config_dict = decoded
        return build_process_config_from_dict(process_name, config_dict, entry)
    except (json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
        logger.error("Failed to parse process config 'process_{}': {}", process_name, exc)
        if entry is not None and is_executor_template(process_name):
            logger.warning(
                "Retaining executor template '{}' from registry defaults",
                process_name,
            )
            return build_process_config_from_dict(
                process_name,
                {},
                entry,
            )
        if config_dict is not None and config_dict.get("enabled") is False:
            logger.warning(
                "Retaining invalid disabled process '{}' as a stop-only tombstone",
                process_name,
            )
            return _build_invalid_disabled_tombstone(
                process_name,
                config_dict,
                entry,
            )
        return None


def import_process_class(
    class_path: str, process_name: str | None = None, template_name: str | None = None
) -> type:
    """Import a class by its fully qualified path.

    Resolution order: the process registry by ``process_name``, then the
    registry by ``template_name`` (configs created FROM a registered
    template store a function-local wrapper class_path that can never be
    imported dynamically), then dynamic import of ``class_path``.

    Args:
        class_path: Fully qualified class path (e.g., "snapper.app.MyClass").
        process_name: Optional process name to check registry first.
        template_name: Optional source-template registry name to check
            when the process name itself is not registered.

    Returns:
        The imported class type.

    Raises:
        TypeError: If the imported object is not a class.
        ImportError: If the class cannot be imported.
    """
    registry = get_registered_processes()
    for key in (process_name, template_name):
        if key and key in registry:
            cls = registry[key].class_ref
            if not isinstance(cls, type):
                raise TypeError(f"{class_path} is not a class")
            return cls
    try:
        module_path, class_name = class_path.rsplit(".", 1)
        module = importlib.import_module(module_path)
        cls = getattr(module, class_name)
        if not isinstance(cls, type):
            raise TypeError(f"{class_path} is not a class")
        return cls
    except (ValueError, ModuleNotFoundError, AttributeError) as e:
        raise ImportError(
            f"Failed to import class '{class_path}' (process_name='{process_name}'): {e}"
        ) from e


async def get_process_configs(settings: AppSettings) -> list[ProcessConfigModel]:
    """Load process configurations from database.

    Reads settings with key prefix "process_" and merges with
    registered process metadata.

    Args:
        settings: Application settings for database URL.

    Returns:
        List of ProcessConfigModel instances.
    """
    repository = get_repository(settings.db_url)
    registry = get_registered_processes()
    async with repository.session() as session:
        result = await session.execute(
            select(Setting).where(
                Setting.key.startswith("process_", autoescape=True),
                *where_active_now(Setting),
            )
        )
        settings_rows = result.scalars().all()
        configs: list[ProcessConfigModel] = []
        for setting in settings_rows:
            process_name = setting.key.removeprefix("process_")
            entry = registry.get(process_name)
            config = resolve_process_config_setting(
                process_name,
                setting.value,
                entry,
            )
            if config is not None:
                configs.append(config)
    return configs
