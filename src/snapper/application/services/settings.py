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
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from fnmatch import fnmatch
from typing import Any
from typing import Final
from uuid import uuid7

import zmq
import zmq.asyncio
from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.futures_keeper.settings import FUTURES_KEEPER_LIVE_EXIT
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_REHEARSAL
from snapper.application.services.ai_integration_flag import AI_INTEGRATION_FLAG_KEY
from snapper.application.services.ai_integration_flag import AiIntegrationFlag
from snapper.application.trade.live_halt import HaltWrite
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import audit_live_halt
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.permissions import has_effective_permission
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.config.android_push import CREDENTIALS_KEY
from snapper.core.financial_account_owner import FINANCIAL_OWNER_SETTING_KEY
from snapper.core.financial_account_owner import FinancialAccountOwnerUnavailableError
from snapper.core.financial_account_owner import canonical_financial_account_owner_policy
from snapper.core.financial_account_owner import parse_financial_account_owner_policy
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.live_loss_risk import LIVE_WALLET_LOSS_LIMIT_DESCRIPTION
from snapper.core.live_loss_risk import LIVE_WALLET_LOSS_LIMIT_EUR
from snapper.core.live_loss_risk import parse_loss_limit
from snapper.core.live_order_risk import LIVE_CAP_REDUCTION_EXEMPTION
from snapper.core.live_order_risk import LIVE_CAP_REDUCTION_EXEMPTION_DESCRIPTION
from snapper.core.live_order_risk import LIVE_NOTIONAL_DEFAULTS
from snapper.core.live_order_risk import LIVE_TRADING_MODE
from snapper.core.live_order_risk import LiveRiskSettingError
from snapper.core.live_order_risk import parse_live_risk_setting
from snapper.core.live_order_risk import require_live_trading_mode
from snapper.core.live_wallet_risk import LIVE_WALLET_DEFAULTS
from snapper.core.process_config import PROCESS_CONFIG_PREFIX
from snapper.data.database_outage import database_outage_boundary
from snapper.data.financial_account_owner_policy_writer import FinancialOwnerPolicyChange
from snapper.data.financial_account_owner_policy_writer import write_financial_owner_policy
from snapper.data.models import Setting
from snapper.data.repository import Scd2UpsertSpec
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import close_and_insert
from snapper.data.repository import close_open_setting
from snapper.data.repository import get_repository
from snapper.data.repository import upsert_scd2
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

REFRESH_TIMEOUT_SECONDS: Final[float] = 2.0
"""Longest wait for one setting in a loop that also takes orders and signals."""


def _parse_iso_utc(value: object) -> datetime | None:
    """Parse an aware ISO-8601 timestamp from a stored exit intent, or return None."""
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return None if parsed.utcoffset() is None else parsed.astimezone(UTC)


def _same_live_exit_account(entry: JsonValue, incoming: JsonObject) -> bool:
    """Report whether a legacy contract-only entry belongs to ``incoming``'s exact account."""
    if not isinstance(entry, dict):
        return False
    return (
        entry.get("wallet_public_id"),
        entry.get("native_account_id"),
        entry.get("environment"),
        entry.get("instrument"),
    ) == (
        incoming.get("wallet_public_id"),
        incoming.get("native_account_id"),
        incoming.get("environment"),
        incoming.get("instrument"),
    )


def _should_replace_live_exit(current: JsonValue, incoming: JsonObject) -> bool:
    """Prevent an older delayed exit write from regressing a newer entry for the same key."""
    if not isinstance(current, dict):
        return True
    current_at = _parse_iso_utc(current.get("asked_at"))
    incoming_at = _parse_iso_utc(incoming.get("asked_at"))
    if current_at is None or incoming_at is None:
        return True
    return incoming_at >= current_at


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

    Keep credentials such as the Android push service account off the
    ZMQ ``system.settings`` topic. Matching is case-insensitive because
    settings keys flow through humans and forms.
    """
    lowered = key.lower()
    return any(fnmatch(lowered, pattern) for pattern in CREDENTIAL_KEY_PATTERNS)


def _known_cap_reduction_value(setting: Setting | None) -> str | None:
    """Keep unknown and out-of-domain values out of the audit payload."""
    if setting is not None and not setting.is_encrypted and setting.value in ("true", "false"):
        return setting.value
    return None


def _known_loss_limit_value(setting: Setting | None) -> str | None:
    """Keep unknown and out-of-domain limits out of the audit payload."""
    if setting is None or setting.is_encrypted:
        return None
    try:
        return str(parse_loss_limit(setting.value))
    except ValueError:
        return None


@dataclass(frozen=True, slots=True)
class _LivePolicy:
    """One live trading setting that only its audited admin writer may change."""

    key: str
    description: str
    audit_type: str
    known_value: Callable[[Setting | None], str | None]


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
        self._refresh_lock = asyncio.Lock()
        self._lifecycle_lock = asyncio.Lock()
        self._loaded = False
        self._zmq_context: zmq.asyncio.Context | None = None
        self._tracker: SequenceTracker = SequenceTracker()
        self._msg_publisher: MessagePublisher | None = None
        self._ai_integration_flag = AiIntegrationFlag(self._read_active_row)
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
        async with self._lifecycle_lock:
            if self._loaded:
                return
            with database_outage_boundary():
                await get_repository(self.db_url).wait_until_ready()
            await self._load_all_settings()
            self._setup_zmq_publisher()
            self._loaded = True

    async def shutdown(self) -> None:
        """Close the shared publisher and make future access initialize it again."""
        async with self._lifecycle_lock:
            self._loaded = False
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

    async def _load_all_settings(self) -> None:
        """Load all settings from database into cache.

        Only the Android push runtime may decrypt its service account.
        Exclude that row before populating the shared process cache.
        """
        repository = get_repository(self.db_url)
        with database_outage_boundary():
            async with repository.session() as session:
                result = await session.execute(
                    select(Setting).where(
                        Setting.key != CREDENTIALS_KEY, *where_active_now(Setting)
                    )
                )
                rows = [
                    (setting.key, setting.value, setting.is_encrypted)
                    for setting in result.scalars().all()
                ]
        cache: dict[str, JsonValue] = {}
        for key, value, is_encrypted in rows:
            raw_value = decrypt_if_encrypted(value, is_encrypted)
            cache[key] = self._parse_value(raw_value)
        self._cache = cache
        logger.info(f"Loaded {len(rows)} settings from database")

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

    def _setup_zmq_publisher(self) -> None:
        """Set up ZMQ publisher for broadcasting changes.

        Per the broker proxy contract (`Publishers ──[connect]──> XSUB
        ── proxy ── XPUB ──[connect]──> Subscribers`), the PUB socket
        connects to the broker's XSUB endpoint.
        """
        context = zmq.asyncio.Context()
        try:
            raw_pub_socket = context.socket(zmq.PUB)
            apply_hwm(raw_pub_socket, sndhwm=HWM_MARKET_DATA)
            raw_pub_socket.connect(self.zmq_broker_xsub)
            publisher = MessagePublisher(ValidatedPublisher(raw_pub_socket), self._tracker)
        except Exception:
            context.destroy(linger=0)
            raise
        self._zmq_context = context
        self._msg_publisher = publisher
        logger.info(f"Settings service connected to ZMQ broker: {self.zmq_broker_xsub}")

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
        row = await self._read_active_row(key)
        if row is None:
            return None
        value, is_encrypted = row
        return self._parse_value(decrypt_if_encrypted(value, is_encrypted))

    async def refresh_key(self, key: str) -> None:
        """Replace one cached setting with its committed database row.

        Consumers of ``system.settings`` call this instead of caching the value
        in the message, so a late or repeated message can't restore an old
        value, a deleted key disappears, and an encrypted one is decrypted.

        The old value stays cached until the read has succeeded. Dropping it
        first would make a database failure look like a deleted setting and
        silently select the reader's default.

        Args:
            key: Setting key named by the message.

        Raises:
            TimeoutError: The read took longer than :data:`REFRESH_TIMEOUT_SECONDS`.
        """
        async with asyncio.timeout(REFRESH_TIMEOUT_SECONDS), self._refresh_lock:
            row = await self._read_active_row(key)
            if row is None:
                self._cache.pop(key, None)
            else:
                self._cache[key] = self._parse_value(decrypt_if_encrypted(*row))

    async def _read_active_row(self, key: str) -> tuple[str, bool] | None:
        """Treat the sender credential as absent even on a ZMQ-triggered refresh."""
        if key == CREDENTIALS_KEY:
            return None
        return await get_repository(self.db_url).get_active_setting_value(key)

    async def ai_integration_enabled(self) -> bool:
        """Return whether AI surfaces may serve; see :class:`AiIntegrationFlag`.

        Returns:
            ``True`` while the gate is open.
        """
        return await self._ai_integration_flag.enabled()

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
        """Close active generic settings while requiring the dedicated reserved policy producer."""
        if key == FINANCIAL_OWNER_SETTING_KEY:
            raise FinancialAccountOwnerUnavailableError("financial_owner_reserved_writer_required")
        repository = get_repository(self.db_url)
        async with repository.session() as session:
            await begin_scd2_write(session)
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

    async def _update_financial_owner_policy(self, value: str, updated_by: str | None) -> None:
        """Use the actual post-lock policy revision for cache and broadcast after its commit."""
        if updated_by is None:
            raise FinancialAccountOwnerUnavailableError("financial_owner_policy_updater_required")
        policy = parse_financial_account_owner_policy(value)
        change = FinancialOwnerPolicyChange(policy=policy, updated_by=updated_by)
        repository = get_repository(self.db_url)
        if not isinstance(repository, SQLAlchemyRepository):
            raise FinancialAccountOwnerUnavailableError(
                "financial_owner_sqlalchemy_writer_required"
            )
        result = await write_financial_owner_policy(repository, change, self._tracker)
        canonical = canonical_financial_account_owner_policy(policy)
        self._cache[FINANCIAL_OWNER_SETTING_KEY] = self._parse_value(canonical)
        if result.changed:
            await self._broadcast_change(
                FINANCIAL_OWNER_SETTING_KEY,
                canonical,
                "financial_owner",
                updated_by,
                now=result.reference.timestamp,
            )
        logger.info("Explicit financial owner policy configuration retained")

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

        Raises:
            ValueError: The key requires a dedicated configuration writer.
            LiveRiskSettingError: A live policy has another writer, or its value
                is outside the domain that the live order path accepts.
        """
        if key == CREDENTIALS_KEY:
            raise ValueError("Android push credentials require dedicated provisioning")
        if key.startswith(PROCESS_CONFIG_PREFIX):
            raise ValueError("Process settings must be updated through process configuration")
        if key == LIVE_CAP_REDUCTION_EXEMPTION:
            raise LiveRiskSettingError(
                "Live cap reduction policy requires its audited admin writer"
            )
        if key == LIVE_WALLET_LOSS_LIMIT_EUR:
            raise LiveRiskSettingError("Live wallet loss limit requires its audited admin writer")
        str_value = self._serialize_value(value)
        if key in LIVE_NOTIONAL_DEFAULTS or key in LIVE_WALLET_DEFAULTS:
            parse_live_risk_setting(key, str_value)
            category = "risk"
        if key == LIVE_TRADING_MODE:
            require_live_trading_mode(str_value)
            category = "risk"
        if key == FINANCIAL_OWNER_SETTING_KEY:
            await self._update_financial_owner_policy(str_value, updated_by)
            return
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
        if key == AI_INTEGRATION_FLAG_KEY:
            self._ai_integration_flag.invalidate()
        await self._broadcast_change(key, encrypted_value, category, updated_by, now=now)
        logger.info(
            f"Setting {key} updated to: {encrypted_value}"
            + (" (encrypted)" if is_encrypted else "")
        )

    async def replace_futures_keeper_rehearsal(
        self, value: JsonValue, expected: JsonValue, updated_by: str
    ) -> bool:
        """Store a rehearsal of the futures keeper if the stored one is still the expected one.

        The comparison runs under the lock of the write. So a request that an operator stores
        at the same moment is never lost.

        Args:
            value: The new request.
            expected: The request that the caller has read, or None if there was none.
            updated_by: Who asks.

        Returns:
            False if the stored request is another one. Then nothing changes.
        """
        text, now = self._serialize_value(value), datetime.now(UTC)

        def revision(existing: Setting | None) -> dict[str, object] | None:
            """Return the new version, or None if somebody else was faster."""
            stored = None if existing is None else self._parse_value(existing.value)
            if stored != expected:
                return None
            return {
                "key": FUTURES_KEEPER_REHEARSAL,
                "value": text,
                "category": "system",
                "description": None,
                "is_encrypted": False,
                "updated_by": updated_by,
                "session_id": self._tracker.session_id,
                "sequence_id": self._tracker.next_sequence("settings"),
            }

        async with get_repository(self.db_url).session() as session:
            await begin_scd2_write(session)
            result = await upsert_scd2(
                session,
                Scd2UpsertSpec(
                    model=Setting,
                    match_filters=[Setting.key == FUTURES_KEEPER_REHEARSAL],
                    bus_time=now,
                    decide=revision,
                    active_only=True,
                ),
            )
            await session.commit()
        if result.outcome == "unchanged":
            return False
        self._cache[FUTURES_KEEPER_REHEARSAL] = value
        await self._broadcast_change(FUTURES_KEEPER_REHEARSAL, text, "system", updated_by, now=now)
        return True

    async def stage_futures_keeper_live_exit(
        self,
        session: AsyncSession,
        storage_key: str,
        intent: JsonObject,
        updated_by: str,
        *,
        now: datetime,
        legacy_instrument_key: str | None = None,
        replay_key: str | None = None,
    ) -> tuple[JsonObject, str]:
        """Stage an account-scoped live exit intent and optional replay record under SCD2 lock.

        Callers commit the outer transaction (for example together with a durable child
        close row) and then call :meth:`publish_staged_setting` so cache and broadcast
        never lead persistence. When ``replay_key`` already exists in the stored map,
        the existing record is preserved unchanged so retries replay the original target.

        Args:
            session: Caller-owned write session already under ``begin_scd2_write``.
            storage_key: Composite account/environment/contract key (or legacy contract key).
            intent: Serialized :class:`LiveExitIntent` document.
            updated_by: Operator identifier stored on the SCD2 revision.
            now: Aware UTC revision timestamp.
            legacy_instrument_key: Optional legacy contract-only key to migrate if matching.
            replay_key: Optional keyed ``flat`` replay key to record atomically.

        Returns:
            Tuple of ``(merged_mapping, serialized_text)`` staged in ``session``.
        """
        merged_box: list[tuple[JsonObject, str]] = []

        def revision(existing: Setting | None) -> dict[str, object] | None:
            """Merge ``intent`` under ``storage_key`` inside the current SCD2 lock."""
            stored = None if existing is None else self._parse_value(existing.value)
            mapping: JsonObject = dict(stored) if isinstance(stored, dict) else {}
            if replay_key is not None and replay_key in mapping:
                text = existing.value if existing is not None else self._serialize_value(mapping)
                merged_box.clear()
                merged_box.append((mapping, text))
                return None
            changed = False
            if replay_key is not None:
                mapping[replay_key] = intent
                changed = True
            current = mapping.get(storage_key)
            legacy_entry = (
                mapping.get(legacy_instrument_key)
                if legacy_instrument_key is not None and legacy_instrument_key != storage_key
                else None
            )
            legacy_same = _same_live_exit_account(legacy_entry, intent)
            can_replace = _should_replace_live_exit(current, intent) and (
                not legacy_same or _should_replace_live_exit(legacy_entry, intent)
            )
            if can_replace:
                mapping[storage_key] = intent
                if legacy_same and legacy_instrument_key is not None:
                    mapping.pop(legacy_instrument_key, None)
                changed = True
            if not changed:
                text = existing.value if existing is not None else self._serialize_value(mapping)
                merged_box.clear()
                merged_box.append((mapping, text))
                return None
            text = self._serialize_value(mapping)
            merged_box.clear()
            merged_box.append((mapping, text))
            if existing is not None and existing.value == text:
                return None
            return {
                "key": FUTURES_KEEPER_LIVE_EXIT,
                "value": text,
                "category": "system",
                "description": None,
                "is_encrypted": False,
                "updated_by": updated_by,
                "session_id": self._tracker.session_id,
                "sequence_id": self._tracker.next_sequence("settings"),
            }

        await upsert_scd2(
            session,
            Scd2UpsertSpec(
                model=Setting,
                match_filters=[Setting.key == FUTURES_KEEPER_LIVE_EXIT],
                bus_time=now,
                decide=revision,
                active_only=True,
            ),
        )
        assert merged_box
        return merged_box[0]

    async def publish_staged_setting(
        self,
        key: str,
        value: JsonValue,
        serialized: str,
        updated_by: str,
        *,
        now: datetime,
    ) -> None:
        """Update local cache and broadcast after an atomic staged setting commit.

        Args:
            key: Setting key committed in the caller's transaction.
            value: Parsed JSON value to cache locally.
            serialized: Serialized text form for the ZMQ broadcast.
            updated_by: Operator identifier recorded on the revision.
            now: Aware UTC commit timestamp.
        """
        self._cache[key] = value
        await self._broadcast_change(key, serialized, "system", updated_by, now=now)

    async def delete_setting(self, key: str, updated_by: str | None = None) -> bool:
        """Close the open version of a setting and make every process forget it.

        The cache and the other processes change only after the commit, so a
        failed delete leaves the stored and the cached value in agreement. The
        key is read again after the commit, because another request may have
        stored a new value by then. If that read fails, the deleted value goes.

        Args:
            key: Setting key to delete.
            updated_by: User who deleted it.

        Returns:
            ``False`` when the key has no open version.

        Raises:
            ValueError: Android push credentials require dedicated provisioning.
        """
        if key == CREDENTIALS_KEY:
            raise ValueError("Android push credentials require dedicated provisioning")
        now = datetime.now(UTC)
        async with get_repository(self.db_url).session() as session:
            await begin_scd2_write(session)
            category = await close_open_setting(session, key, now)
            await session.commit()
        if category is None:
            return False
        try:
            await self.refresh_key(key)
        except Exception as exc:
            logger.error(f"Reading deleted setting {key} again failed: {type(exc).__name__}")
            self._cache.pop(key, None)
        if key == AI_INTEGRATION_FLAG_KEY:
            self._ai_integration_flag.invalidate()
        await self._broadcast_change(key, None, category, updated_by, now=now)
        logger.info(f"Setting {key} deleted")
        return True

    async def set_live_cap_reduction_exemption(self, value: str, principal: AuthPrincipal) -> None:
        """Change the live cap opt-in and audit it atomically under the admin grant.

        Args:
            value: Exact stored policy text, true or false.
            principal: Authenticated user requesting the change.

        Raises:
            PermissionError: The principal cannot configure this policy.
            LiveRiskSettingError: The supplied value is outside the policy domain.
        """
        self._require_live_policy_admin(principal, "Live cap reduction policy")
        if value not in ("true", "false"):
            raise LiveRiskSettingError("Live cap reduction policy accepts only true or false text")
        await self._set_live_policy(
            _LivePolicy(
                LIVE_CAP_REDUCTION_EXEMPTION,
                LIVE_CAP_REDUCTION_EXEMPTION_DESCRIPTION,
                "live-cap-reduction-exemption-set",
                _known_cap_reduction_value,
            ),
            value,
            principal,
        )

    async def set_live_wallet_loss_limit(self, value: str, principal: AuthPrincipal) -> None:
        """Change the loss limit of the live wallet and audit it atomically.

        Args:
            value: EUR limit as decimal text, above 0 and at most 50.
            principal: Authenticated user requesting the change.

        Raises:
            PermissionError: The principal cannot configure this policy.
            LiveRiskSettingError: The supplied value is outside the policy domain.
        """
        self._require_live_policy_admin(principal, "Live wallet loss limit")
        try:
            limit = str(parse_loss_limit(value))
        except ValueError as exc:
            raise LiveRiskSettingError(str(exc)) from exc
        await self._set_live_policy(
            _LivePolicy(
                LIVE_WALLET_LOSS_LIMIT_EUR,
                LIVE_WALLET_LOSS_LIMIT_DESCRIPTION,
                "live-wallet-loss-limit-set",
                _known_loss_limit_value,
            ),
            limit,
            principal,
        )

    @staticmethod
    def _require_live_policy_admin(principal: AuthPrincipal, policy: str) -> None:
        """Refuse everybody but an active human with the system configuration grant."""
        if (
            not has_effective_permission(
                principal.role,
                principal.permissions,
                principal.permission_scope_version,
                Permission.CONFIGURE_SYSTEM,
            )
            or not principal.is_active
            or principal.delegate_public_id is not None
        ):
            raise PermissionError(f"{policy} requires configure:system")

    async def _set_live_policy(
        self, policy: _LivePolicy, value: str, principal: AuthPrincipal
    ) -> None:
        """Replace one live policy and write its audit row in the same transaction."""
        tracker = self._tracker
        now = datetime.now(UTC)
        previous: str | None = None

        def revision(existing: Setting | None) -> dict[str, object]:
            """Record the previous value under the same lock as the replacement."""
            nonlocal previous
            previous = policy.known_value(existing)
            return {
                "key": policy.key,
                "value": value,
                "category": "risk",
                "description": policy.description,
                "is_encrypted": False,
                "updated_by": principal.username,
                "session_id": tracker.session_id,
                "sequence_id": tracker.next_sequence("settings"),
            }

        async with get_repository(self.db_url).session() as session:
            await begin_scd2_write(session)
            result = await upsert_scd2(
                session,
                Scd2UpsertSpec(
                    model=Setting,
                    match_filters=[Setting.key == policy.key],
                    bus_time=now,
                    decide=revision,
                    allow_insert=True,
                    active_only=True,
                ),
            )
            assert result.row is not None
            audit_live_halt(
                session,
                policy.audit_type,
                {
                    "key": policy.key,
                    "before": previous,
                    "after": value,
                    "user_public_id": principal.user_public_id,
                },
                HaltWrite(
                    LiveHaltActor("owner", principal.username, "rest"),
                    result.row.timestamp,
                    tracker,
                ),
            )
            await session.commit()
        self._cache[policy.key] = value == "true" if value in ("true", "false") else value
        await self._broadcast_change(policy.key, value, "risk", principal.username, now=now)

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

        A credential-shaped key is never broadcast with a value. Its deletion
        carries none, and the other processes must stop using the credential.

        Args:
            key: Changed setting key.
            value: New value (encrypted if applicable), or ``None`` for a
                deletion, which goes out as empty text.
            category: Setting category.
            updated_by: Optional user identifier.
            now: Shared timestamp for the entire operation.
        """
        if not self._msg_publisher:
            logger.warning("ZMQ publisher not available, skipping broadcast")
            return
        if value is not None and _looks_like_credential_key(key):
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
            value=value or "",
            category=category,
            updated_by=updated_by,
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
                select(Setting).where(
                    Setting.key != CREDENTIALS_KEY,
                    Setting.category == category,
                    *where_active_now(Setting),
                )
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
