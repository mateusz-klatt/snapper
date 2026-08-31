"""Settings service module.

This module provides a centralized settings management service.
It handles:
- Loading settings from database with caching
- Encryption of sensitive settings
- Real-time settings updates via ZMQ broadcast
- Settings retrieval by category
"""

import asyncio
import contextlib
import json
from datetime import UTC
from datetime import datetime
from fnmatch import fnmatch
from typing import Any
from uuid import uuid7

import zmq
import zmq.asyncio
from loguru import logger
from sqlalchemy import select

from snapper.core.json_types import JsonValue
from snapper.data.models import Setting
from snapper.data.repository import close_and_insert
from snapper.data.repository import get_repository
from snapper.data.repository import where_active_now
from snapper.infrastructure.security.encryption import decrypt_if_encrypted
from snapper.infrastructure.security.encryption import encrypt_if_sensitive
from snapper.infrastructure.security.encryption import force_encrypt_if_cleartext
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.infrastructure.validated_socket import HWM_MARKET_DATA
from snapper.messaging.infrastructure.validated_socket import ValidatedPublisher
from snapper.messaging.infrastructure.validated_socket import apply_hwm
from snapper.messaging.schemas.data import SettingChangedData
from snapper.messaging.topics.builders import system_topic

CREDENTIAL_KEY_PATTERNS: tuple[str, ...] = (
    "*_api_key",
    "*_api_secret",
    "*_private_key*",
    "*_credential*",
    "*_secret",
    "*_secret_key*",
    "*_password",
    "*_token",
    "*_refresh_token*",
)


def _looks_like_credential_key(key: str) -> bool:
    """Return True if the setting key matches a credential-shaped glob.

    Defense in depth: even though credentials live in the dedicated
    ``wallet_credentials`` table with Fernet encryption, an
    administrator could still accidentally insert a credential-shaped
    row into ``settings`` (or a regression could reintroduce one). This
    helper guarantees that any such row never reaches the ZMQ
    ``system.settings`` topic regardless of how it ended up in the
    database. Pattern matching is intentionally case-insensitive
    because settings keys flow through humans and forms.
    """
    lowered = key.lower()
    return any(fnmatch(lowered, pattern) for pattern in CREDENTIAL_KEY_PATTERNS)


class SettingsService:
    """Singleton service for managing application settings.

    Provides centralized settings management with
    Database-backed persistence
    In-memory caching for fast reads
    Encryption support for sensitive values
    ZMQ broadcast on changes for distributed sync
    Uses singleton pattern - same instance returned for same parameters.

    Attributes:
        db_url: Database connection URL.
        zmq_broker_xsub: ZMQ broker XSUB address (publishers connect here
            per the broker proxy contract documented in
            `BootstrapSettingsLoader`). The legacy parameter name was
            `zmq_broker_xpub`, but publishers must connect to XSUB.
            Connecting PUB to XPUB does not deliver through the
            XSUB/XPUB proxy.
    """

    _instance: SettingsService | None = None
    _init_params: tuple[str, str] | None = None
    _initialized: bool = False

    def __new__(
        cls,
        db_url: str,
        zmq_broker_xsub: str,
    ) -> SettingsService:
        """Create or return existing singleton instance.

        Returns same instance if called with identical parameters.

        Args:
            db_url: Database connection URL.
            zmq_broker_xsub: ZMQ broker XSUB endpoint (publishers connect
                here per the broker proxy contract).

        Returns:
            SettingsService singleton instance.
        """
        current_params = (db_url, zmq_broker_xsub)
        if cls._instance is not None and cls._init_params == current_params:
            return cls._instance
        instance = super().__new__(cls)
        cls._instance = instance
        cls._init_params = current_params
        return instance

    def __init__(
        self,
        db_url: str,
        zmq_broker_xsub: str,
    ) -> None:
        """Initialize the settings service.

        Only runs once per singleton instance.

        Args:
            db_url: Database connection URL.
            zmq_broker_xsub: ZMQ broker XSUB endpoint (publishers connect
                here per the broker proxy contract).
        """
        if self._initialized:
            return
        self.db_url = db_url
        self.zmq_broker_xsub = zmq_broker_xsub
        self._cache: dict[str, JsonValue] = {}
        self._loaded = False
        self._zmq_context: zmq.asyncio.Context | None = None
        self._tracker: SequenceTracker = SequenceTracker()
        self._msg_publisher: MessagePublisher | None = None
        self._initialized = True

    async def initialize(self) -> None:
        """Initialize the service by loading settings and setting up ZMQ.

        Waits for the database to accept connections before the first query
        (:meth:`Repository.wait_until_ready`) so a host reboot that starts
        this container ahead of Postgres does not surface as
        ConnectionRefusedError tracebacks during boot. This is the earliest
        DB access for both the ``server`` and ``feed-engine`` boots (both
        reach it via ``get_settings_service``), so gating it here covers the
        whole startup.
        """
        await get_repository(self.db_url).wait_until_ready()
        await self._load_all_settings()
        await self._setup_zmq_publisher()

    async def shutdown(self) -> None:
        """Shutdown the service and cleanup resources."""
        if self._msg_publisher:
            with contextlib.suppress(Exception):
                self._msg_publisher.setsockopt(zmq.LINGER, 0)
            with contextlib.suppress(Exception):
                self._msg_publisher.close()
            self._msg_publisher = None
        if self._zmq_context:
            with contextlib.suppress(Exception):
                self._zmq_context.term()
            self._zmq_context = None
        logger.info("SettingsService shutdown complete")
        await asyncio.sleep(0)

    async def _load_all_settings(self) -> None:
        """Load all settings from database into cache.

        Decrypts encrypted values and parses JSON/primitive types.
        """
        repository = get_repository(self.db_url)
        async with repository.session() as session:
            result = await session.execute(select(Setting).where(*where_active_now(Setting)))
            settings = result.scalars().all()
            self._cache = {}
            for setting in settings:
                raw_value = decrypt_if_encrypted(setting.value, setting.is_encrypted)
                self._cache[setting.key] = self._parse_value(raw_value)
            self._loaded = True
            logger.info(f"Loaded {len(settings)} settings from database")

    def _parse_value(self, value: str) -> JsonValue:
        """Parse string value to appropriate Python type.

        Attempts parsing in order: JSON, bool, int, float, string.

        Args:
            value: Raw string value from database.

        Returns:
            Parsed value as appropriate Python type.
        """
        try:
            parsed: JsonValue = json.loads(value)
            return parsed
        except (json.JSONDecodeError, TypeError):
            pass
        if value.lower() in ("true", "false"):
            return value.lower() == "true"
        try:
            return int(value)
        except ValueError:
            pass
        try:
            return float(value)
        except ValueError:
            pass
        return value

    def _serialize_value(self, value: Any) -> str:
        """Serialize Python value to string for storage.

        Args:
            value: Value to serialize.

        Returns:
            String representation for database storage.
        """
        if isinstance(value, (dict, list)):
            return json.dumps(value)
        elif isinstance(value, bool):
            return "true" if value else "false"
        else:
            return str(value)

    async def _setup_zmq_publisher(self) -> None:
        """Set up ZMQ publisher for broadcasting changes.

        Per the broker proxy contract (`Publishers ──[connect]──> XSUB
        ── proxy ── XPUB ──[connect]──> Subscribers`), the PUB socket
        connects to the broker's XSUB endpoint.
        """
        self._zmq_context = zmq.asyncio.Context()
        raw_pub_socket = self._zmq_context.socket(zmq.PUB)
        apply_hwm(raw_pub_socket, sndhwm=HWM_MARKET_DATA)
        raw_pub_socket.connect(self.zmq_broker_xsub)
        self._msg_publisher = MessagePublisher(ValidatedPublisher(raw_pub_socket), self._tracker)
        logger.info(f"Settings service connected to ZMQ broker: {self.zmq_broker_xsub}")
        await asyncio.sleep(0)

    def get_setting(self, key: str, default: Any = None) -> Any:
        """Get a setting value from cache.

        Args:
            key: Setting key to retrieve.
            default: Default value if not found.

        Returns:
            Setting value or default.
        """
        if not self._loaded:
            logger.warning(f"Settings not loaded yet, returning default for {key}")
            return default
        return self._cache.get(key, default)

    async def get_setting_fresh(self, key: str) -> JsonValue:
        """Read the active value for ``key`` directly from the database.

        Deliberately bypasses the in-memory cache and the ZMQ-refreshed
        path used by :meth:`get_setting`. The cache is best-effort — a
        lost ``system.settings`` broadcast leaves it stale — which is
        unacceptable for a safety interlock whose whole purpose is that
        an operator change is guaranteed to be honoured on the next
        submit. Delegates the temporal query to
        :meth:`Repository.get_active_setting_value`, which matches the
        active SCD2 version by the ``known_to`` sentinel (clock-free, so
        a committed change survives cross-host clock skew — unlike the
        caller-clock ``where_active`` window) and raises on a duplicate
        active row rather than masking it; this service owns only the
        decryption and type parsing.

        Args:
            key: Setting key to read.

        Returns:
            The decrypted, type-parsed value, or ``None`` when no active
            row exists for ``key``.

        Raises:
            MultipleResultsFound: If more than one active row exists for
                ``key`` (a corruption the caller must treat as unsafe).
        """
        repository = get_repository(self.db_url)
        row = await repository.get_active_setting_value(key)
        if row is None:
            return None
        value, is_encrypted = row
        return self._parse_value(decrypt_if_encrypted(value, is_encrypted))

    async def get_setting_raw_fresh(self, key: str) -> str | None:
        """Read the EXACT stored string for ``key`` from the database.

        The canonical read for security interlocks. Unlike
        :meth:`get_setting_fresh` it does NOT run the stored value
        through :meth:`_parse_value`, because that parser is
        deliberately permissive for ordinary configuration: ``json.loads``
        tolerates surrounding whitespace (``' true '`` becomes the
        boolean ``True``) and the fallback lower-cases (``'TRUE'``
        becomes ``True``). An interlock that compares the parsed value
        would therefore open on stored strings that were never a
        canonical enable. This method hands the caller the bytes that
        are actually in the active row so the caller can compare them
        exactly.

        Encrypted rows return ``None`` rather than plaintext: an
        interlock flag has no legitimate reason to be encrypted, the
        ciphertext can never equal a canonical marker, and returning
        ``None`` keeps the read fail-closed without teaching this method
        to decrypt values it must not compare.

        Args:
            key: Setting key to read.

        Returns:
            The raw stored string for the active row, or ``None`` when
            no active row exists for ``key`` or the active row is
            encrypted.

        Raises:
            MultipleResultsFound: If more than one active row exists for
                ``key`` (a corruption the caller must treat as unsafe).
        """
        repository = get_repository(self.db_url)
        row = await repository.get_active_setting_value(key)
        if row is None:
            return None
        value, is_encrypted = row
        if is_encrypted:
            logger.error(
                f"Setting '{key}' is stored encrypted; refusing to serve it as a raw "
                "interlock value (failing closed)"
            )
            return None
        return value

    def invalidate_key(self, key: str) -> None:
        """Drop ``key`` from the in-process cache.

        The public entry point for the ``system.settings`` invalidation
        contract: every bus frame — update AND delete — is a pure
        invalidation signal, never a value carrier. Consumers that hold
        their own derived state call this (or :meth:`refresh_key`, which
        wraps it) so the next read cannot serve a value that predates
        the broadcast.

        Args:
            key: Setting key to evict. Absent keys are a no-op.
        """
        self._cache.pop(key, None)

    async def refresh_key(self, key: str) -> JsonValue:
        """Invalidate ``key`` and repopulate it from the committed DB row.

        The invalidation half of the ``system.settings`` contract paired
        with the fresh read that makes it usable. Ordering matters and is
        the whole point: the cache entry is dropped FIRST, then the
        active row is read, so a concurrently-arriving stale value can
        never be reinstated after the eviction.

        Because the value comes from the database and never from a bus
        payload, out-of-order frames are harmless — a delayed delete
        frame that arrives after a newer update simply triggers another
        read of the same committed state. That is why the wire needs no
        monotonic revision number.

        Args:
            key: Setting key to invalidate and re-read.

        Returns:
            The freshly-read, decrypted, type-parsed value, or ``None``
            when no active row exists. A ``None`` result leaves the key
            absent from the cache so readers fall back to their
            defaults.
        """
        self._cache.pop(key, None)
        value = await self.get_setting_fresh(key)
        if value is not None:
            self._cache[key] = value
        return value

    async def _close_and_insert_setting(
        self,
        key: str,
        value: str,
        category: str,
        description: str | None,
        is_encrypted: bool,
        updated_by: str | None,
        now: datetime,
    ) -> None:
        """Close active setting and insert new version (SCD Type 2)."""
        repository = get_repository(self.db_url)
        async with repository.session() as session:
            await close_and_insert(
                session=session,
                model=Setting,
                match_filters=[Setting.key == key],
                new_values={
                    "key": key,
                    "value": value,
                    "category": category,
                    "description": description,
                    "is_encrypted": is_encrypted,
                    "updated_by": updated_by,
                    "session_id": self._tracker.session_id,
                    "sequence_id": self._tracker.next_sequence("settings"),
                },
                bus_time=now,
            )
            await session.commit()

    async def update_setting(
        self,
        key: str,
        value: Any,
        category: str = "system",
        description: str | None = None,
        updated_by: str | None = None,
        force_encrypt_cleartext: bool = True,
    ) -> None:
        """Update or create a setting.

        Updates database, cache, and broadcasts change via ZMQ.

        Args:
            key: Setting key.
            value: New value (any serializable type).
            category: Setting category. Defaults to "system".
            description: Optional description.
            updated_by: Optional user identifier.
            force_encrypt_cleartext: Whether to encrypt sensitive values.
        """
        str_value = self._serialize_value(value)
        if force_encrypt_cleartext:
            encrypted_value, is_encrypted = force_encrypt_if_cleartext(key, str_value)
        else:
            encrypted_value, is_encrypted = encrypt_if_sensitive(key, str_value)
        now = datetime.now(UTC)
        await self._close_and_insert_setting(
            key=key,
            value=encrypted_value,
            category=category,
            description=description,
            is_encrypted=is_encrypted,
            updated_by=updated_by,
            now=now,
        )
        self._cache[key] = value
        await self._broadcast_change(key, encrypted_value, category, updated_by, now=now)
        logger.info(
            f"Setting {key} updated to: {encrypted_value}"
            + (" (encrypted)" if is_encrypted else "")
        )

    async def delete_setting(
        self,
        key: str,
        updated_by: str | None = None,
    ) -> bool:
        """Soft-delete a setting and propagate through the update mechanism.

        Mirrors :meth:`update_setting`'s three-step invalidation
        contract so a delete can never leave a fail-stale cache:
        (1) bitemporally close the active DB row, (2) evict the key
        from the in-process cache so same-process readers observe the
        deletion immediately (before this method existed, the REST
        delete route closed the row directly and the previously
        cached value — e.g. an enabled feature flag — stayed served
        until restart), (3) broadcast the change on
        ``system.settings`` with ``deleted=True`` so cross-process
        subscribers POP the key from their caches (see
        :class:`~snapper.messaging.schemas.data.SettingChangedData`)
        instead of assigning the placeholder empty-string value.

        The transactional close itself lives in
        :meth:`Repository.close_active_setting_row` (the temporal
        sentinel query belongs to the repository layer): a
        ``SELECT ... FOR UPDATE`` on the active row, a close
        conditioned on the sentinel so a lost race updates zero rows,
        one retry against the superseding row, and a loud failure when
        contention wins twice — keeping the route's 404 contract
        truthful (True means an active version was really closed,
        False means none existed).

        Args:
            key: Setting key to delete.
            updated_by: Optional user identifier stamped on the
                broadcast envelope for audit parity with updates.

        Returns:
            True when an active row existed and was closed. False when
            no active row matched ``key`` — nothing is broadcast, but
            the cache entry (which cannot legitimately exist without
            an active row) is still evicted defensively.

        Raises:
            RuntimeError: If the conditioned close lost the race twice
                in a row. The active row still exists, so neither True
                (nothing was closed) nor False (the route would 404 a
                key that exists) would be honest; the caller sees a
                genuine contention failure and may retry.
        """
        repository = get_repository(self.db_url)
        now = datetime.now(UTC)
        category = await repository.close_active_setting_row(key, now)
        if category is None:
            self._cache.pop(key, None)
            return False
        self._cache.pop(key, None)
        await self._broadcast_change(key, None, category, updated_by, now=now)
        logger.info(f"Setting {key} deleted (row closed, cache evicted, change broadcast)")
        return True

    async def _broadcast_change(
        self,
        key: str,
        value: str | None,
        category: str,
        updated_by: str | None = None,
        *,
        now: datetime,
    ) -> None:
        """Broadcast setting change via ZMQ.

        Args:
            key: Changed setting key.
            value: New value (encrypted if applicable), or ``None`` for
                a delete — only :meth:`delete_setting` passes ``None``,
                which goes on the wire as the empty-string placeholder
                plus the explicit ``deleted=True`` marker so
                subscribers pop the key from their caches instead of
                assigning. The update path always passes a ``str``.
            category: Setting category.
            updated_by: Optional user identifier.
            now: Shared timestamp for the entire operation.
        """
        if not self._msg_publisher:
            logger.warning("ZMQ publisher not available, skipping broadcast")
            return
        if _looks_like_credential_key(key):
            logger.warning(
                f"Refusing to broadcast credential-shaped setting key '{key}' on system.settings"
            )
            return
        topic = system_topic("settings")
        envelope = SettingChangedData(
            public_id=str(uuid7()),
            timestamp=now,
            session_id=self._msg_publisher.tracker.session_id,
            sequence_id=self._msg_publisher.tracker.next_sequence(topic),
            key=key,
            value=value if value is not None else "",
            category=category,
            updated_by=updated_by,
            deleted=value is None,
        )
        try:
            await self._msg_publisher.send(topic, envelope)
            logger.debug(f"Broadcasted setting change: {key}")
        except Exception as e:
            logger.error(f"Failed to broadcast setting change: {e}")

    async def get_all_settings(self) -> dict[str, JsonValue]:
        """Get all settings from cache.

        Returns:
            Copy of settings cache dict.
        """
        await asyncio.sleep(0)
        return self._cache.copy()

    async def get_settings_by_category(self, category: str) -> dict[str, JsonValue]:
        """Get settings filtered by category.

        Loads directly from database to ensure accuracy.

        Args:
            category: Category to filter by.

        Returns:
            Dict of settings in the specified category.
        """
        repository = get_repository(self.db_url)
        async with repository.session() as session:
            result = await session.execute(
                select(Setting).where(Setting.category == category, *where_active_now(Setting))
            )
            settings = result.scalars().all()
            decrypted_settings = {}
            for setting in settings:
                raw_value = decrypt_if_encrypted(setting.value, setting.is_encrypted)
                decrypted_settings[setting.key] = self._parse_value(raw_value)
            return decrypted_settings

    @classmethod
    def get_instance(
        cls,
        db_url: str | None = None,
        zmq_broker_xsub: str | None = None,
    ) -> SettingsService | None:
        """Get existing singleton or create new one.

        Args:
            db_url: Database URL (required for new instance).
            zmq_broker_xsub: ZMQ broker XSUB endpoint (publishers
                connect here per the broker proxy contract). Required
                for new instance.

        Returns:
            SettingsService instance or None if parameters missing.
        """
        if cls._instance is None:
            if db_url is None or zmq_broker_xsub is None:
                return None
            cls._instance = SettingsService(db_url, zmq_broker_xsub)
        return cls._instance

    @classmethod
    def clear_instance(cls) -> None:
        """Clear the singleton instance.

        Useful for testing or reinitializing with different parameters.
        """
        cls._instance = None
        cls._init_params = None


async def get_settings_service(
    db_url: str,
    zmq_broker_xsub: str,
) -> SettingsService:
    """Get or create an initialized SettingsService.

    Convenience function that gets the singleton and initializes
    it if not already loaded.

    Args:
        db_url: Database connection URL.
        zmq_broker_xsub: ZMQ broker XSUB endpoint (publishers connect
            here per the broker proxy contract).

    Returns:
        Initialized SettingsService instance.
    """
    instance = SettingsService.get_instance(db_url, zmq_broker_xsub)
    assert instance is not None, "get_instance should never return None with required params"
    if not instance._loaded:
        await instance.initialize()
    return instance
