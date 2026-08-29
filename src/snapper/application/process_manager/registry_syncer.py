"""Process registry synchronization service.

Synchronizes the in-memory process registry with database
configurations, creating new entries and updating existing
ones with current metadata.
"""

import json
from collections.abc import Iterable
from datetime import UTC
from datetime import datetime
from enum import Enum
from typing import Any
from typing import cast
from uuid import uuid7

from loguru import logger
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.process_manager.delegate_config_guard import (
    validate_delegate_config_references,
)
from snapper.application.process_manager.models import ProcessRegistryEntry
from snapper.application.process_manager.models import RegisterableProcess
from snapper.application.process_manager.registry import get_registered_processes
from snapper.config.settings import AppSettings
from snapper.core.json_types import JsonObject
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessMode
from snapper.core.types import ProcessRoleEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Setting
from snapper.data.repository import Repository
from snapper.data.repository import close_and_insert
from snapper.data.repository import get_repository
from snapper.data.repository import where_active_now
from snapper.data.repository import where_canonical_current
from snapper.messaging.infrastructure.publisher import SequenceTracker

_SETTINGS_TOPIC = "settings"


class ProcessConfigRevisionConflictError(RuntimeError):
    """Raised when a config write targets a superseded physical version."""


def _seeded_identity_params_for_registry_name(registry_name: str) -> tuple[str, ...]:
    """Return the seeded-identity param names registered under a process name.

    Class paths cannot be used to resolve this: every dynamic strategy
    wrapper shares one function-local class path, so a class-path lookup is
    ambiguous across strategies. The registry is keyed by process name, so
    the caller passes the process's source-template name (for template
    instances) or its own name.

    Args:
        registry_name: Registry key of the process.

    Returns:
        The registered process's seeded-identity params, or empty when no
        entry matches (a non-scoped or unregistered process).
    """
    entry = get_registered_processes().get(registry_name)
    return entry.seeded_identity_params if entry is not None else ()


def _mint_missing_seeded_identities(
    parameters: object, seeded_identity_params: tuple[str, ...]
) -> bool:
    """Fill empty seeded-identity params under ``params`` with fresh UUID7s.

    Fill-if-empty per key: an already-populated value is never rotated
    because it correlates committed review rows; only an empty or missing
    value is minted. Mutates ``parameters['params']`` in place.

    Args:
        parameters: Process ``parameters`` mapping, mutated in place.
        seeded_identity_params: Nested ``params`` keys to mint.

    Returns:
        True if at least one key was minted.
    """
    if not seeded_identity_params or not isinstance(parameters, dict):
        return False
    nested = parameters.get("params")
    if not isinstance(nested, dict):
        return False
    minted = False
    for key in seeded_identity_params:
        current = nested.get(key)
        if not (isinstance(current, str) and current):
            nested[key] = str(uuid7())
            minted = True
    return minted


class ProcessRegistrySyncer:
    """Synchronizes process registry with database configurations.

    Handles creating new database entries for newly registered processes
    and updating existing entries when metadata changes.

    Attributes:
        settings: Application settings for database access.
    """

    def __init__(self, settings: AppSettings) -> None:
        """Initialize the registry syncer.

        Args:
            settings: Application settings for database URL.
        """
        self.settings = settings
        self._tracker = SequenceTracker()

    @staticmethod
    async def _lock_authorized_process_config(
        session: AsyncSession,
        *,
        name: str,
        config_key: str,
        expected_revision_id: int,
    ) -> Setting:
        """Lock the exact canonical config revision authorized by a route.

        The comparison is against the physical SCD-2 row ID and canonical
        open-ended marker, not ``where_active_now``. A time-anchored predicate
        is unsafe for a waiter: after a concurrent writer closes revision A,
        A can still be historically active at the waiter's earlier timestamp
        and pass a stale authorization check. PostgreSQL re-evaluates this
        exact ``id + known_to`` predicate after the row lock is released, so a
        closed A cannot be returned as current.

        Args:
            session: Transactional session used for the subsequent write.
            name: Process name, used in errors.
            config_key: Physical ``Setting.key`` natural key.
            expected_revision_id: Row ID observed during authorization.

        Returns:
            The locked, still-current authorized Setting row.

        Raises:
            KeyError: If the process no longer has a current config row.
            ProcessConfigRevisionConflictError: If another current revision
                exists or the selected row does not match the expected ID.
        """
        result = await session.execute(
            select(Setting)
            .where(
                Setting.key == config_key,
                Setting.id == expected_revision_id,
                *where_canonical_current(Setting),
            )
            .with_for_update()
        )
        existing = result.scalar_one_or_none()
        if existing is not None:
            if existing.id != expected_revision_id:
                raise ProcessConfigRevisionConflictError(
                    f"Process '{name}' configuration changed during authorization"
                )
            return existing

        current_result = await session.execute(
            select(Setting.id)
            .where(Setting.key == config_key, *where_canonical_current(Setting))
            .limit(1)
        )
        if current_result.scalar_one_or_none() is not None:
            raise ProcessConfigRevisionConflictError(
                f"Process '{name}' configuration changed during authorization"
            )
        raise KeyError(f"Process '{name}' is not configured")

    async def _supersede_authorized_process_config(
        self,
        session: AsyncSession,
        *,
        name: str,
        existing: Setting,
        value: str,
        updated_by: str,
    ) -> None:
        """CAS-close one locked config row and stage its exact successor.

        This deliberately does not use the generic temporal
        ``close_and_insert`` helper. That helper re-selects by a freshly
        captured bus-time interval; a clock-behind writer could miss the row
        it already authorized, and SQLite cannot enforce its ``FOR UPDATE``.
        The physical UPDATE below is the shared compare-and-swap boundary for
        both desired-state and scope writers: only the expected, still-open
        row may be closed, and its affected-row count must be exactly one.

        Args:
            session: Transactional session holding (where supported) the row
                lock acquired by :meth:`_lock_authorized_process_config`.
            name: Process name, used in conflict errors.
            existing: Exact authorized current row and source metadata.
            value: Fully serialized successor configuration.
            updated_by: Principal recorded in the temporal audit trail.

        Raises:
            ProcessConfigRevisionConflictError: If the row was closed between
                the read and UPDATE (notably on databases without row locks).
        """
        config_key = f"process_{name}"
        bus_time = max(datetime.now(UTC), existing.timestamp)
        closed = await session.execute(
            update(Setting)
            .where(
                Setting.id == existing.id,
                Setting.key == config_key,
                *where_canonical_current(Setting),
            )
            .values(known_to=bus_time)
        )
        if int(cast(Any, closed).rowcount or 0) != 1:
            raise ProcessConfigRevisionConflictError(
                f"Process '{name}' configuration changed during authorization"
            )
        session.add(
            Setting(
                key=config_key,
                value=value,
                category=existing.category,
                description=existing.description,
                is_encrypted=existing.is_encrypted,
                updated_by=updated_by,
                public_id=existing.public_id,
                timestamp=bus_time,
                known_to=KNOWN_TO_MAX,
                session_id=self._tracker.session_id,
                sequence_id=self._tracker.next_sequence(_SETTINGS_TOPIC),
            )
        )

    def _get_defaults_from_entry(self, entry: ProcessRegistryEntry) -> JsonObject:
        """Extract default configuration values from registry entry.

        Args:
            entry: ProcessRegistryEntry from the registry.

        Returns:
            Dictionary of default configuration values.
        """
        return {
            "enabled": entry.enabled,
            "mode": entry.mode,
            "parameters": {},
            "lifecycle": entry.lifecycle,
            "role": entry.role,
            "tags": list(entry.tags),
            "parameters_schema": entry.parameters_schema,
        }

    async def _create_process_config_in_db(
        self, name: str, class_path: str, method: str, defaults: dict[str, Any]
    ) -> None:
        """Create a new process configuration Setting row in the database.

        Args:
            name: Process name.
            class_path: Fully qualified class path.
            method: Entry method name.
            defaults: Default configuration values.
        """
        repository = get_repository(self.settings.db_url)
        config_dict: dict[str, Any] = {
            "enabled": defaults["enabled"],
            "mode": defaults["mode"],
            "class": class_path,
            "method": method,
            "parameters": defaults["parameters"],
            "lifecycle": (
                defaults["lifecycle"].value
                if isinstance(defaults["lifecycle"], ProcessLifecycleEnum)
                else str(defaults["lifecycle"])
            ),
            "role": (
                defaults["role"].value
                if isinstance(defaults["role"], ProcessRoleEnum)
                else str(defaults["role"])
            ),
        }
        tags_default = defaults.get("tags")
        if isinstance(tags_default, (list, tuple, set)):
            config_dict["tags"] = [str(tag) for tag in cast(Iterable[Any], tags_default)]
        parameters_schema_default = defaults.get("parameters_schema")
        if parameters_schema_default is not None:
            config_dict["parameters_schema"] = parameters_schema_default
        async with repository.session() as session:
            setting = Setting(
                key=f"process_{name}",
                value=json.dumps(config_dict),
                category="process",
                timestamp=datetime.now(UTC),
                session_id=self._tracker.session_id,
                sequence_id=self._tracker.next_sequence(_SETTINGS_TOPIC),
            )
            session.add(setting)
            await session.commit()
        logger.info(f"Created database config for process '{name}'")

    def _sync_parameters_from_entry(
        self,
        name: str,
        config_dict: dict[str, Any],
        entry: ProcessRegistryEntry,
    ) -> bool:
        """Sync parameters from registry entry into config_dict if missing.

        Args:
            name: Process name for logging.
            config_dict: Mutable config dictionary.
            entry: ProcessRegistryEntry from the registry.

        Returns:
            True if config_dict was updated.
        """
        parameters = config_dict.get("parameters", {})
        if parameters:
            logger.debug(f"Process '{name}' already has database config with parameters")
            return False
        cls = entry.class_ref
        try:
            default_parameters = cls.get_default_parameters(self.settings)
        except Exception as e:
            logger.debug(f"Process '{name}' get_default_parameters failed: {e}")
            default_parameters = {}
        if not default_parameters:
            logger.debug(f"Process '{name}' has empty default parameters")
            return False
        config_dict["parameters"] = default_parameters
        return True

    @staticmethod
    def _sync_enum_field(
        config_dict: dict[str, Any],
        field_key: str,
        meta_value: Any,
    ) -> bool:
        """Sync an enum field from metadata to config_dict.

        Args:
            config_dict: Mutable config dictionary.
            field_key: Key in config_dict to check/update.
            meta_value: Metadata value (enum or string).

        Returns:
            True if config_dict was updated.
        """
        new_value = meta_value.value if isinstance(meta_value, Enum) else str(meta_value)
        if config_dict.get(field_key) == new_value:
            return False
        config_dict[field_key] = new_value
        return True

    @staticmethod
    def _sync_tags_from_entry(
        config_dict: dict[str, Any],
        entry: ProcessRegistryEntry,
    ) -> bool:
        """Sync tags from registry entry to config_dict if not present.

        Args:
            config_dict: Mutable config dictionary.
            entry: ProcessRegistryEntry from the registry.

        Returns:
            True if config_dict was updated.
        """
        if "tags" in config_dict or not entry.tags:
            return False
        config_dict["tags"] = [str(tag) for tag in entry.tags]
        return True

    def _apply_entry_updates(
        self,
        name: str,
        config_dict: dict[str, Any],
        entry: ProcessRegistryEntry,
    ) -> bool:
        """Apply all registry entry updates to an existing config_dict.

        Args:
            name: Process name for logging.
            config_dict: Mutable config dictionary.
            entry: ProcessRegistryEntry from the registry.

        Returns:
            True if any field was updated.
        """
        updated = self._sync_parameters_from_entry(name, config_dict, entry)
        updated = self._sync_enum_field(config_dict, "lifecycle", entry.lifecycle) or updated
        updated = self._sync_enum_field(config_dict, "role", entry.role) or updated
        updated = self._sync_tags_from_entry(config_dict, entry) or updated
        if "parameters_schema" not in config_dict and entry.parameters_schema is not None:
            config_dict["parameters_schema"] = entry.parameters_schema
            updated = True
        if _mint_missing_seeded_identities(
            config_dict.get("parameters"), entry.seeded_identity_params
        ):
            updated = True
        return updated

    async def _sync_new_process(self, name: str, entry: ProcessRegistryEntry) -> None:
        """Create database config for a newly registered process.

        Args:
            name: Process name.
            entry: ProcessRegistryEntry from the registry.
        """
        cls: type[RegisterableProcess] = entry.class_ref
        defaults = self._get_defaults_from_entry(entry)
        try:
            defaults["parameters"] = cls.get_default_parameters(self.settings)
        except Exception as e:
            logger.warning(f"Failed to get default parameters for '{name}': {e}, using empty dict")
            defaults["parameters"] = {}
        _mint_missing_seeded_identities(defaults.get("parameters"), entry.seeded_identity_params)
        await self._create_process_config_in_db(
            name=name,
            class_path=entry.class_path,
            method=entry.method,
            defaults=defaults,
        )

    async def _sync_existing_process(
        self,
        name: str,
        entry: ProcessRegistryEntry,
        existing: Setting,
        repository: Repository,
    ) -> None:
        """Update database config for an existing registered process.

        Args:
            name: Process name.
            entry: ProcessRegistryEntry from the registry.
            existing: Existing Setting row from database.
            repository: Database repository for update operations.
        """
        try:
            config_dict = json.loads(existing.value)
        except json.JSONDecodeError as e:
            logger.error(f"Failed to parse config for '{name}': {e}")
            return
        if not self._apply_entry_updates(name, config_dict, entry):
            return
        config_key = f"process_{name}"
        async with repository.session() as update_session:
            now = datetime.now(UTC)
            await close_and_insert(
                session=update_session,
                model=Setting,
                match_filters=[Setting.key == config_key],
                new_values={
                    "key": config_key,
                    "value": json.dumps(config_dict, indent=4),
                    "category": existing.category,
                    "description": existing.description,
                    "is_encrypted": existing.is_encrypted,
                    "updated_by": "sync_registry",
                    "session_id": self._tracker.session_id,
                    "sequence_id": self._tracker.next_sequence(_SETTINGS_TOPIC),
                },
                bus_time=now,
            )
            await update_session.commit()
            logger.info(
                "Updated process '{}' metadata in database",
                name,
            )

    async def sync_registry_to_database(self) -> None:
        """Synchronize process registry with database configurations.

        Creates missing database entries and updates existing ones
        with current metadata from the registry. Each process is synced
        inside its own fault boundary: a failure on one process (for
        example a non-JSON-serializable default parameter) is logged and
        skipped so a single malformed registration cannot abort server
        startup and cascade to services that wait on its healthcheck.
        """
        registry = get_registered_processes()
        logger.info(f"Syncing {len(registry)} registered processes to database")
        repository = get_repository(self.settings.db_url)
        for name, entry in registry.items():
            try:
                config_key = f"process_{name}"
                async with repository.session() as session:
                    result = await session.execute(
                        select(Setting).where(Setting.key == config_key, *where_active_now(Setting))
                    )
                    existing = result.scalar_one_or_none()
                if existing is None:
                    await self._sync_new_process(name, entry)
                else:
                    await self._sync_existing_process(name, entry, existing, repository)
            except Exception as exc:
                logger.exception(
                    f"Failed to sync process '{name}' to database; skipping it so server "
                    f"startup is not blocked: {exc!r}"
                )

    async def create_process_config(
        self,
        *,
        name: str,
        class_path: str,
        method: str,
        enabled: bool,
        mode: ProcessMode,
        parameters: dict[str, Any],
        lifecycle: ProcessLifecycleEnum,
        role: ProcessRoleEnum,
        tags: Iterable[str],
        parameters_schema: JsonObject | None = None,
        note: str | None = None,
        template: str | None = None,
    ) -> None:
        """Create a new process configuration in the database.

        Args:
            name: Unique process name.
            class_path: Fully qualified class path.
            method: Entry method name.
            enabled: Whether process is enabled for autostart.
            mode: Execution mode (thread/process).
            parameters: Constructor parameters dict.
            lifecycle: Process lifecycle type.
            role: Process role category.
            tags: Process tags for grouping.
            parameters_schema: Optional JSON schema for parameters.
            note: Optional description note.
            template: Source-template registry name (persisted so class
                resolution can use the registry when the stored
                class_path is a function-local wrapper).

        Raises:
            ValueError: If process name already exists.
        """
        validate_delegate_config_references(name, template, parameters)
        repository = get_repository(self.settings.db_url)
        config_key = f"process_{name}"
        _mint_missing_seeded_identities(
            parameters, _seeded_identity_params_for_registry_name(template or name)
        )
        config_dict: dict[str, Any] = {
            "enabled": enabled,
            "mode": mode,
            "class": class_path,
            "method": method,
            "parameters": parameters,
            "lifecycle": lifecycle.value,
            "role": role.value,
        }
        tags_list = [str(tag) for tag in tags]
        if tags_list:
            config_dict["tags"] = tags_list
        if parameters_schema is not None:
            config_dict["parameters_schema"] = parameters_schema
        if note is not None:
            config_dict["note"] = note
        if template is not None:
            config_dict["template"] = template
        async with repository.session() as session:
            existing = await session.execute(
                select(Setting).where(Setting.key == config_key, *where_active_now(Setting))
            )
            if existing.scalar_one_or_none() is not None:
                raise ValueError(f"Process '{name}' is already configured")
            setting = Setting(
                key=config_key,
                value=json.dumps(config_dict, indent=4),
                category="process",
                timestamp=datetime.now(UTC),
                session_id=self._tracker.session_id,
                sequence_id=self._tracker.next_sequence(_SETTINGS_TOPIC),
            )
            session.add(setting)
            await session.commit()

    async def update_process_config(
        self,
        *,
        name: str,
        enabled: bool | None = None,
        restart_nonce: str | None = None,
        updated_by: str,
        expected_revision_id: int,
    ) -> None:
        """Mutate the desired-state fields of an existing process config.

        Loads the active ``process_<name>`` Setting and persists a new
        bitemporal version via an exact-row CAS close-and-insert (the SCD-2 UPDATE path —
        NOT the INSERT-only :meth:`create_process_config`, which 409s on an
        existing key). Only ``enabled`` and/or ``restart_nonce`` are
        mutated; the rest of the config JSON round-trips untouched, so
        registry-synced fields and any unknown keys survive. A missing
        scoped-strategy seeded-identity token is additionally back-filled
        fill-if-empty here, so a desired-state edit migrates a legacy
        empty token without ever rotating a populated one. Writing the
        same value again is a harmless identical version (idempotency is
        enforced downstream by the reconcile loop, which no-ops when the
        nonce equals the one it last applied).

        Args:
            name: Process name whose desired state to mutate.
            enabled: New enabled flag, or None to leave it unchanged.
            restart_nonce: New restart generation token (a client-minted
                uuid), or None to leave it unchanged. A changed nonce makes
                the reconcile loop bounce the process.
            updated_by: Principal recorded in the temporal audit trail so
                operator edits are distinguishable from ``sync_registry``.
            expected_revision_id: Physical ID of the exact active Setting row
                whose role and scope were authorized by the caller. The row is
                locked and compared before mutation.

        Raises:
            KeyError: If no active config exists for ``name`` (the REST
                layer maps this to 404).
            ProcessConfigRevisionConflictError: If another writer superseded
                the authorized config before this write acquired its lock.
        """
        repository = get_repository(self.settings.db_url)
        config_key = f"process_{name}"
        async with repository.session() as session:
            existing = await self._lock_authorized_process_config(
                session,
                name=name,
                config_key=config_key,
                expected_revision_id=expected_revision_id,
            )
            config_dict = json.loads(existing.value)
            if enabled is not None:
                config_dict["enabled"] = enabled
            if restart_nonce is not None:
                config_dict["restart_nonce"] = restart_nonce
            _mint_missing_seeded_identities(
                config_dict.get("parameters"),
                _seeded_identity_params_for_registry_name(str(config_dict.get("template") or name)),
            )
            await self._supersede_authorized_process_config(
                session,
                name=name,
                existing=existing,
                value=json.dumps(config_dict, indent=4),
                updated_by=updated_by,
            )
            await session.commit()

    async def update_process_config_parameters(
        self,
        *,
        name: str,
        parameters: dict[str, Any],
        updated_by: str,
        expected_revision_id: int,
    ) -> dict[str, Any]:
        """Replace the ``parameters`` subtree of an existing process config.

        The scope-editor SCD-2 UPDATE path loads the active
        ``process_<name>`` Setting, swaps its ``parameters`` for the caller's
        already-authorized values, back-fills any missing seeded-identity token
        fill-if-empty, and persists a new bitemporal version via an exact-row
        CAS close-and-insert. Resolution and canonicalization belong to the route;
        this writer stores the supplied parameter tree. Every other config key
        (``class``, ``role``,
        ``mode``, ``template``, ``enabled``, ``restart_nonce``, ...)
        round-trips untouched, and NO ``restart_nonce`` is minted — the change
        applies only when the process is next (re)started.

        Args:
            name: Process name whose parameters to replace.
            parameters: The new full ``parameters`` dict to persist.
            updated_by: Principal recorded in the temporal audit trail so
                operator edits are distinguishable from ``sync_registry``.
            expected_revision_id: Physical ID of the exact active Setting row
                whose strategy scope was authorized by the caller.

        Returns:
            The persisted ``parameters`` dict (after the seeded-identity
            back-fill), so callers can echo the saved scope.

        Raises:
            KeyError: If no active config exists for ``name`` (the REST layer
                maps this to 404).
            ProcessConfigRevisionConflictError: If another writer superseded
                the authorized config before this write acquired its lock.
        """
        repository = get_repository(self.settings.db_url)
        config_key = f"process_{name}"
        async with repository.session() as session:
            existing = await self._lock_authorized_process_config(
                session,
                name=name,
                config_key=config_key,
                expected_revision_id=expected_revision_id,
            )
            config_dict = json.loads(existing.value)
            template_name = config_dict.get("template")
            validate_delegate_config_references(
                name,
                str(template_name) if template_name is not None else None,
                parameters,
            )
            config_dict["parameters"] = parameters
            _mint_missing_seeded_identities(
                config_dict.get("parameters"),
                _seeded_identity_params_for_registry_name(str(config_dict.get("template") or name)),
            )
            await self._supersede_authorized_process_config(
                session,
                name=name,
                existing=existing,
                value=json.dumps(config_dict, indent=4),
                updated_by=updated_by,
            )
            await session.commit()
            return dict(config_dict["parameters"])
