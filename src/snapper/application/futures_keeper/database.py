"""The database side of the futures target keeper.

Every call ends after a few seconds. A database that hangs must not keep the loop from
closing a position in time.
"""

import asyncio
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import date
from datetime import datetime
from decimal import Decimal
from typing import Final
from typing import cast

from loguru import logger

from snapper.application.futures_keeper.settings import FUTURES_KEEPER_LIVE_EXIT
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_REHEARSAL
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_REQUEST
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_SWITCH
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_TARGETS
from snapper.application.futures_keeper.settings import KeeperInstructions
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.futures_keeper.settings import KeeperTarget
from snapper.application.futures_keeper.settings import LiveExitIntent
from snapper.application.futures_keeper.settings import is_legacy_live_close
from snapper.application.futures_keeper.settings import is_legacy_rehearsal_request
from snapper.application.futures_keeper.settings import read_switch
from snapper.application.services.settings import SettingsService
from snapper.application.trade.live_halt import read_fenced_live_halt
from snapper.application.trade.live_halt import read_live_halt
from snapper.config.credentials import CredentialResolver
from snapper.core.futures_keeper_requests import REQUEST_EXPIRED
from snapper.core.futures_keeper_requests import ConclusiveNoExecutionEvidence
from snapper.core.futures_keeper_requests import KeeperAccountBinding
from snapper.core.futures_keeper_requests import KeeperAccountSlot
from snapper.core.futures_keeper_requests import KeeperCredential
from snapper.core.futures_keeper_requests import KeeperRequestAction
from snapper.core.futures_keeper_requests import KeeperRequestConflictError
from snapper.core.futures_keeper_requests import KeeperRequestEnvironment
from snapper.core.futures_keeper_requests import KeeperRequestStatus
from snapper.core.futures_keeper_requests import KeeperRoundBinding
from snapper.core.futures_keeper_requests import KeeperVerifiedAccount
from snapper.core.futures_keeper_requests import NewKeeperCloseRequest
from snapper.core.futures_keeper_requests import NewKeeperOpenRequest
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.live_order_risk import LIVE_TRADING_MODE
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_halt_store import resolve_credential_binding
from snapper.data.futures_keeper_halt_store import resolve_live_keeper_account_binding
from snapper.data.futures_keeper_halt_store import resolve_live_keeper_exit_binding
from snapper.data.futures_keeper_halt_store import resolve_single_live_wallet_id
from snapper.data.futures_keeper_request_store import KeeperNow
from snapper.data.futures_keeper_request_store import bind_open_round
from snapper.data.futures_keeper_request_store import claim_next_request
from snapper.data.futures_keeper_request_store import enqueue_close_request
from snapper.data.futures_keeper_request_store import enqueue_open_request
from snapper.data.futures_keeper_request_store import find_request_by_idempotency_key
from snapper.data.futures_keeper_request_store import get_request_by_id
from snapper.data.futures_keeper_request_store import latest_request_for_mode
from snapper.data.futures_keeper_request_store import latest_wallet_close_times
from snapper.data.futures_keeper_request_store import list_active_wallet_requests
from snapper.data.futures_keeper_request_store import mark_request_closed
from snapper.data.futures_keeper_request_store import mark_request_closing
from snapper.data.futures_keeper_request_store import mark_request_expired
from snapper.data.futures_keeper_request_store import mark_request_open
from snapper.data.futures_keeper_request_store import mark_request_refused
from snapper.data.futures_keeper_request_store import mark_request_venue_unknown
from snapper.data.futures_keeper_request_store import settle_sent_request_no_execution
from snapper.data.futures_keeper_request_store import settle_unknown_opening
from snapper.data.futures_target_keeper_store import insert_keeper_records
from snapper.data.futures_target_keeper_store import load_records
from snapper.data.futures_target_keeper_store import store_records
from snapper.data.models import FuturesKeeperRequest
from snapper.data.repository import Repository
from snapper.data.repository import begin_scd2_write
from snapper.infrastructure.exchanges.kraken_futures_keeper_venue import KrakenFuturesKeeperVenue
from snapper.infrastructure.network.egress_context import egress_identity

type RunningAccountResolver = Callable[
    [str | None, KeeperRequestEnvironment | None],
    Awaitable[KeeperVerifiedAccount | None],
]

DATABASE_PATIENCE: Final[float] = 5.0
"""Longest wait in seconds for one of the calls below."""


@dataclass(frozen=True, slots=True)
class LiveManualRequest:
    """Detached immutable view of one durable ``futures_keeper_requests`` row.

    Attributes:
        public_id: Durable UUID handle of the request.
        parent_open_public_id: Originating open UUID for ``close`` rows, else None.
        wallet_public_id: Local wallet UUID owning the keeper account.
        native_account_id: Verified Kraken Futures native account UID.
        environment: Explicit venue environment (``production`` or ``demo``).
        credential_public_id: Pinned credential UUID.
        credential_timestamp: Exact revision timestamp of the pinned credential.
        identity_proof_public_id: Retained native identity proof UUID.
        identity_proof_digest: SHA-256 digest of the retained identity proof.
        requested_by_user_public_id: Requesting owner or operator UUID.
        mode: ``live`` or ``dry_run``.
        instrument: Canonical keeper perpetual contract.
        action: ``open`` or ``close``.
        idempotency_key: Caller idempotency key.
        side: Opening trade side for ``open`` rows, else None.
        size: Requested contract size for ``open`` rows, else None.
        reference_price: Reference price for ``open`` rows, else None.
        reference_price_at: Aware timestamp of ``reference_price``, else None.
        trading_day: Bound round trading day, or None before binding.
        round_number: Bound positive manual round number, or None before binding.
        first_sent_client_order_id: Bound opening ``SENT`` client order ID, or None.
        status: Current durable lifecycle state.
        refusal_code: Machine-readable refusal code when ``status == 'refused'``.
        created_at: Aware creation timestamp.
        expires_at: Hard opening expiry timestamp for ``open`` rows, else None.
        claimed_at: Aware claim timestamp, or None while ``queued``.
        opened_at: Immutable timestamp when an ``open`` became filled, else None.
        resolved_at: Aware terminal resolution timestamp, or None while active.
    """

    public_id: str
    parent_open_public_id: str | None
    wallet_public_id: str
    native_account_id: str
    environment: KeeperRequestEnvironment
    credential_public_id: str
    credential_timestamp: datetime
    identity_proof_public_id: str
    identity_proof_digest: str
    requested_by_user_public_id: str
    mode: KeeperMode
    instrument: str
    action: KeeperRequestAction
    idempotency_key: str
    side: TradeSideEnum | None
    size: Decimal | None
    reference_price: Decimal | None
    reference_price_at: datetime | None
    trading_day: date | None
    round_number: int | None
    first_sent_client_order_id: str | None
    status: KeeperRequestStatus
    refusal_code: str | None
    created_at: datetime
    expires_at: datetime | None
    claimed_at: datetime | None
    opened_at: datetime | None
    resolved_at: datetime | None

    @property
    def slot(self) -> KeeperAccountSlot:
        """Return the stable native-account concurrency slot of this request.

        Returns:
            Canonical :class:`KeeperAccountSlot`.
        """
        return KeeperAccountSlot(self.native_account_id, self.environment, self.mode)

    def is_on(self, key: KeeperAccountBinding | KeeperVerifiedAccount | None) -> bool:
        """Report whether a key belongs to the account of this request.

        A rotated key of the same account does, so it can still close what is open there.

        Args:
            key: Proven account of the loaded key, or None while nobody knows it.

        Returns:
            True only for a proven key of the same account and environment.
        """
        return key is not None and key.account_slot(self.mode) == self.slot

    def is_made_with(self, key: KeeperAccountBinding | None) -> bool:
        """Report whether the request was made with exactly this revision of the key.

        Args:
            key: Proven account of the loaded key, or None while nobody knows it.

        Returns:
            True only if account, environment, credential and its revision are the same.
        """
        own = KeeperCredential(
            self.environment, self.credential_public_id, self.credential_timestamp
        )
        return key is not None and self.is_on(key) and key.credential == own

    def to_status_dict(self) -> JsonObject:
        """Project safe public status fields for operator JSON output.

        Returns:
            JSON-serializable status summary without credentials or secrets.
        """
        return {
            "public_id": self.public_id,
            "parent_open_public_id": self.parent_open_public_id,
            "wallet_public_id": self.wallet_public_id,
            "environment": self.environment,
            "mode": self.mode,
            "instrument": self.instrument,
            "action": self.action,
            "side": None if self.side is None else self.side.value,
            "size": None if self.size is None else str(self.size),
            "status": self.status,
            "refusal_code": self.refusal_code,
            "round_number": self.round_number,
            "created_at": self.created_at.isoformat(),
            "expires_at": None if self.expires_at is None else self.expires_at.isoformat(),
            "resolved_at": None if self.resolved_at is None else self.resolved_at.isoformat(),
        }


def _snapshot(row: FuturesKeeperRequest) -> LiveManualRequest:
    """Copy ORM columns into a detached :class:`LiveManualRequest`."""
    return LiveManualRequest(
        public_id=row.public_id,
        parent_open_public_id=row.parent_open_public_id,
        wallet_public_id=row.wallet_public_id,
        native_account_id=row.native_account_id,
        environment=cast(KeeperRequestEnvironment, row.environment),
        credential_public_id=row.credential_public_id,
        credential_timestamp=row.credential_timestamp.astimezone(UTC),
        identity_proof_public_id=row.identity_proof_public_id,
        identity_proof_digest=row.identity_proof_digest,
        requested_by_user_public_id=row.requested_by_user_public_id,
        mode=cast(KeeperMode, row.mode),
        instrument=row.instrument,
        action=cast(KeeperRequestAction, row.action),
        idempotency_key=row.idempotency_key,
        side=None if row.side is None else TradeSideEnum(row.side),
        size=None if row.size is None else Decimal(row.size),
        reference_price=None if row.reference_price is None else Decimal(row.reference_price),
        reference_price_at=(
            None if row.reference_price_at is None else row.reference_price_at.astimezone(UTC)
        ),
        trading_day=row.trading_day,
        round_number=row.round_number,
        first_sent_client_order_id=row.first_sent_client_order_id,
        status=cast(KeeperRequestStatus, row.status),
        refusal_code=row.refusal_code,
        created_at=row.created_at.astimezone(UTC),
        expires_at=None if row.expires_at is None else row.expires_at.astimezone(UTC),
        claimed_at=None if row.claimed_at is None else row.claimed_at.astimezone(UTC),
        opened_at=None if row.opened_at is None else row.opened_at.astimezone(UTC),
        resolved_at=None if row.resolved_at is None else row.resolved_at.astimezone(UTC),
    )


class KeeperTables:
    """Reads and writes everything that the loop needs from the database.

    Every method raises whatever goes wrong, and ``TimeoutError`` when it takes too long.
    """

    def __init__(
        self,
        repository: Repository,
        settings: SettingsService,
        *,
        running_account_resolver: RunningAccountResolver | None = None,
    ) -> None:
        """Remember where to read and write.

        Args:
            repository: Database of signals, records, manual requests, and the stop.
            settings: Settings, always read from the database and never from the cache.
            running_account_resolver: Optional callback verifying the active Kraken
                Futures account directly when stored identity proofs are unavailable.
        """
        self._repository = repository
        self._settings = settings
        self._running_account_resolver = running_account_resolver

    async def read_instructions(self) -> KeeperInstructions:
        """Read the active keeper settings, the trading mode, and the stop.

        Never reads legacy live open requests from ``futures_keeper_request``; only a
        pre-cutover close-only live ``flat`` carries across upgrade. Account-bound early
        live exits are read from ``futures_keeper_live_exit``.

        Returns:
            What the settings and stop say right now.
        """
        async with asyncio.timeout(DATABASE_PATIENCE):
            fresh = self._settings.get_setting_fresh
            legacy = await fresh(FUTURES_KEEPER_REQUEST)
            live_exits = await fresh(FUTURES_KEEPER_LIVE_EXIT)
            carried = (
                legacy
                if is_legacy_live_close(legacy) or is_legacy_rehearsal_request(legacy)
                else None
            )
            return KeeperInstructions(
                switch=read_switch(await fresh(FUTURES_KEEPER_SWITCH)),
                targets=await fresh(FUTURES_KEEPER_TARGETS),
                request=carried,
                obstacle=await self._read_obstacle(),
                rehearsal=await fresh(FUTURES_KEEPER_REHEARSAL),
                live_exits=live_exits,
            )

    async def save_live_exit(self, intent: LiveExitIntent) -> None:
        """Persist an account- and round-scoped early live exit intent under the SCD2 lock.

        Args:
            intent: Validated account- and round-scoped reduce-only exit intent.
        """
        commit_now = datetime.now(UTC)
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)
            staged_mapping, staged_text = await self._settings.stage_futures_keeper_live_exit(
                session,
                intent.instrument,
                intent.document,
                intent.asked_by,
                now=commit_now,
            )
            await session.commit()
        await self._settings.publish_staged_setting(
            FUTURES_KEEPER_LIVE_EXIT,
            staged_mapping,
            staged_text,
            intent.asked_by,
            now=commit_now,
        )

    async def _read_obstacle(self) -> str | None:
        """Return why the platform allows no live opening order."""
        if await self._settings.get_setting_fresh(LIVE_TRADING_MODE) != "enabled":
            return "live trading is not enabled"
        async with self._repository.session() as session:
            stop = await read_live_halt(session)
        return "the stop is set" if stop.latched else None

    async def read_wish(self, target: KeeperTarget, now: datetime) -> KeeperWish | None:
        """Read what the strategy wants today.

        Args:
            target: Strategy and plan of the contract.
            now: Current time.

        Returns:
            Its newest signal since the start of the opening time, or None without one.
        """
        plan = target.plan
        today = now.astimezone(plan.zone).date()
        async with asyncio.timeout(DATABASE_PATIENCE):
            signals = await self._repository.get_signals(
                since=plan.moment(today, plan.open_from).astimezone(UTC),
                limit=1,
                as_of=now,
                instrument=plan.scope.instrument,
                strategy=target.strategy_name,
                exchange=ExchangeEnum.PAPER,
            )
        if not signals:
            return None
        [signal] = signals
        side = TradeSideEnum(signal["side"]) if signal["strength"] > 0 else None
        return KeeperWish(side, signal["fired_at"], signal["reason"])

    async def load(self, mode: KeeperMode) -> dict[KeeperScope, list[KeeperRecord]]:
        """Read all records of one mode.

        Args:
            mode: ``live`` or ``dry_run``.

        Returns:
            The records per wallet and contract, oldest first.
        """
        async with asyncio.timeout(DATABASE_PATIENCE):
            return await load_records(self._repository, mode)

    async def save(self, records: Sequence[KeeperRecord]) -> int:
        """Store records and commit.

        Args:
            records: Records to store, at least one.

        Returns:
            How many of them were new.
        """
        async with asyncio.timeout(DATABASE_PATIENCE):
            return await store_records(self._repository, records)

    async def claim_live_opening(
        self,
        record: KeeperRecord,
        *,
        manual_request_id: str | None = None,
        key: KeeperAccountBinding | None = None,
        now: KeeperNow | None = None,
    ) -> bool:
        """Commit a new live opening record (and optional manual binding) under the stop fence.

        Acquires locks in strict global order: shared ``snapper.live_halt`` first,
        then ``futures_keeper_account`` and ``futures_keeper_wallet`` when binding a
        durable manual open request. Only after that it reads the time and compares the
        request with the key, both in the transaction that writes the record.

        Args:
            record: The live opening order's ``sent`` record.
            manual_request_id: Optional claimed manual open UUID to bind atomically.
            key: Proven account and revision of the key that will sign the order. A manual
                request needs it, and it has to be the key that the request was made with.
            now: Optional clock, or an explicit aware UTC timestamp, for the expiry.

        Returns:
            Whether this transaction committed the claim for a new order.

        Raises:
            ValueError: If the record is outside the live opening path, or a manual request
                comes without a key.
        """
        if (record.order.scope.mode, record.order.purpose, record.event) != ("live", "open", SENT):
            raise ValueError("A live opening claim needs its sent record")
        if manual_request_id is not None and key is None:
            raise ValueError("An opening by hand needs the proven account of the key")
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)
            if (await read_fenced_live_halt(session)).latched:
                return False
            if manual_request_id is not None:
                binding = KeeperRoundBinding(
                    record.order.trading_day,
                    record.order.round_number,
                    record.order.client_order_id,
                )
                try:
                    bound = await bind_open_round(session, manual_request_id, binding, now=now)
                except KeeperRequestConflictError as exc:
                    if exc.code == REQUEST_EXPIRED:
                        await mark_request_expired(session, manual_request_id, now=now)
                        await session.commit()
                    else:
                        await session.rollback()
                    return False
                if (
                    bound.wallet_public_id != record.order.scope.wallet_public_id
                    or bound.instrument != record.order.scope.instrument
                    or bound.side != record.side.value
                    or not _snapshot(bound).is_made_with(key)
                ):
                    await session.rollback()
                    return False
            inserted = await insert_keeper_records(session, [record])
            if inserted != 1:
                await session.rollback()
                return False
            await session.commit()
        return True

    async def save_request(self, request: KeeperRequest) -> None:
        """Store a rehearsal request in ``futures_keeper_rehearsal``.

        Args:
            request: The new rehearsal request.

        Raises:
            ValueError: If called with ``mode='live'`` (retired setting path).
        """
        if request.mode == "live":
            raise ValueError("Live manual keeper requests must use the durable request store")
        async with asyncio.timeout(DATABASE_PATIENCE):
            await self._settings.update_setting(
                FUTURES_KEEPER_REHEARSAL,
                request.document,
                updated_by=request.asked_by,
            )

    async def replace_rehearsal(self, request: KeeperRequest, expected: JsonValue) -> bool:
        """Store a request for a rehearsal, unless another one arrived in the meantime.

        This never touches a request with real money.

        Args:
            request: The new request.
            expected: The request that the caller has seen, as it is stored, or None.

        Returns:
            False if the stored request is another one. Then nothing changes.
        """
        async with asyncio.timeout(DATABASE_PATIENCE):
            return await self._settings.replace_futures_keeper_rehearsal(
                request.document, expected, updated_by=request.asked_by
            )

    async def turn_off(self) -> None:
        """Set the switch to off, so that nothing is opened any more, also after a restart."""
        async with asyncio.timeout(DATABASE_PATIENCE):
            await self._settings.update_setting(
                FUTURES_KEEPER_SWITCH, "off", updated_by="futures_keeper"
            )

    async def resolve_live_binding(
        self,
        *,
        wallet_public_id: str | None = None,
        environment: KeeperRequestEnvironment | None = None,
    ) -> KeeperAccountBinding:
        """Resolve and verify the active Kraken Futures live account binding.

        Args:
            wallet_public_id: Optional target wallet UUID.
            environment: Optional explicit environment filter.

        Returns:
            Verified :class:`KeeperAccountBinding`.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            return await resolve_live_keeper_account_binding(
                session, wallet_public_id=wallet_public_id, environment=environment
            )

    async def resolve_live_exit_binding(
        self,
        *,
        wallet_public_id: str | None = None,
        environment: KeeperRequestEnvironment | None = None,
    ) -> KeeperAccountBinding:
        """Resolve the wallet's latest verified account binding for reduce-only ``flat`` exits.

        Args:
            wallet_public_id: Optional target wallet UUID.
            environment: Optional explicit environment filter.

        Returns:
            Latest verified :class:`KeeperAccountBinding` for the wallet.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            return await resolve_live_keeper_exit_binding(
                session, wallet_public_id=wallet_public_id, environment=environment
            )

    async def resolve_loaded_binding(
        self, wallet_public_id: str, credential: KeeperCredential
    ) -> KeeperAccountBinding:
        """Find out which Kraken account the key of an executor belongs to.

        Args:
            wallet_public_id: Wallet of the executor.
            credential: Environment and exact revision of the loaded key.

        Returns:
            Verified :class:`KeeperAccountBinding` of exactly this key.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            return await resolve_credential_binding(session, wallet_public_id, credential)

    async def resolve_live_running_account(
        self,
        *,
        wallet_public_id: str | None = None,
        environment: KeeperRequestEnvironment | None = None,
    ) -> KeeperVerifiedAccount | None:
        """Verify the active Kraken Futures account directly when stored proofs are unavailable.

        Args:
            wallet_public_id: Optional target wallet UUID.
            environment: Optional explicit environment filter.

        Returns:
            Directly verified :class:`KeeperVerifiedAccount`, or None if unavailable.
        """
        async with asyncio.timeout(DATABASE_PATIENCE):
            if self._running_account_resolver is not None:
                return await self._running_account_resolver(wallet_public_id, environment)
            return await self._verify_running_account_direct(wallet_public_id, environment)

    async def _verify_running_account_direct(
        self,
        wallet_public_id: str | None,
        environment: KeeperRequestEnvironment | None,
    ) -> KeeperVerifiedAccount | None:
        """Verify the wallet's active Kraken Futures credential directly against Kraken."""
        try:
            async with self._repository.session() as session:
                resolved_wallet = await resolve_single_live_wallet_id(session, wallet_public_id)
            creds = await CredentialResolver(self._repository).get_credentials(
                exchange=ExchangeEnum.KRAKEN_FUTURES.value,
                wallet_public_id=resolved_wallet,
            )
            raw_env = creds.get("environment", "production")
            if raw_env not in ("production", "demo"):
                return None
            resolved_env = cast(KeeperRequestEnvironment, raw_env)
            if environment is not None and resolved_env != environment:
                return None
            api_key, api_secret = creds.get("api_key"), creds.get("api_secret")
            if not api_key or not api_secret:
                return None
            with egress_identity(
                exchange=ExchangeEnum.KRAKEN_FUTURES.value,
                traffic_class="private",
                owner="futures_keeper_flat",
                operation="read_account_uid",
            ):
                venue = KrakenFuturesKeeperVenue(
                    api_key, api_secret, sandbox=resolved_env == "demo"
                )
                try:
                    uid = await venue.read_account_uid()
                finally:
                    venue.close()
            return KeeperVerifiedAccount(resolved_wallet, uid, resolved_env)
        except Exception as exc:
            logger.warning(
                "Futures keeper: direct running-account verification failed: {}",
                type(exc).__name__,
            )
            return None

    async def enqueue_live_open(
        self, request: NewKeeperOpenRequest, *, now: datetime | None = None
    ) -> LiveManualRequest:
        """Store one durable live manual open request and commit.

        Args:
            request: Validated manual open request.
            now: Optional explicit aware UTC timestamp.

        Returns:
            Detached snapshot of the stored or replayed request.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            row = await enqueue_open_request(session, request, now=now)
            await session.commit()
            return _snapshot(row)

    async def enqueue_live_close(
        self, request: NewKeeperCloseRequest, *, now: datetime | None = None
    ) -> LiveManualRequest:
        """Atomically store one durable live child close request and its live exit intent.

        Args:
            request: Validated manual close request bound to an open handle.
            now: Optional explicit aware UTC timestamp.

        Returns:
            Detached snapshot of the stored or replayed close request.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)
            row = await enqueue_close_request(session, request, now=now)
            snapshot = _snapshot(row)
            assert (
                snapshot.trading_day is not None
                and snapshot.round_number is not None
                and snapshot.first_sent_client_order_id is not None
            )
            intent = LiveExitIntent(
                wallet_public_id=snapshot.wallet_public_id,
                native_account_id=snapshot.native_account_id,
                environment=snapshot.environment,
                instrument=snapshot.instrument,
                trading_day=snapshot.trading_day,
                round_number=snapshot.round_number,
                first_sent_client_order_id=snapshot.first_sent_client_order_id,
                asked_at=snapshot.created_at,
                asked_by=snapshot.requested_by_user_public_id,
            )
            commit_now = (now or datetime.now(UTC)).astimezone(UTC)
            staged_mapping, staged_text = await self._settings.stage_futures_keeper_live_exit(
                session,
                intent.instrument,
                intent.document,
                intent.asked_by,
                now=commit_now,
            )
            await session.commit()
        await self._settings.publish_staged_setting(
            FUTURES_KEEPER_LIVE_EXIT,
            staged_mapping,
            staged_text,
            intent.asked_by,
            now=commit_now,
        )
        return snapshot

    async def get_live_request(self, public_id: str) -> LiveManualRequest | None:
        """Fetch one durable manual request by UUID.

        Args:
            public_id: Durable request UUID.

        Returns:
            Detached snapshot, or None when absent.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            row = await get_request_by_id(session, public_id)
            return None if row is None else _snapshot(row)

    async def find_live_request_by_idempotency_key(
        self, requested_by_user_public_id: str, idempotency_key: str
    ) -> LiveManualRequest | None:
        """Look up an existing durable request by owner UUID and idempotency key.

        Args:
            requested_by_user_public_id: Requesting owner UUID.
            idempotency_key: Caller idempotency key.

        Returns:
            Detached snapshot, or None when absent.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            row = await find_request_by_idempotency_key(
                session, requested_by_user_public_id, idempotency_key
            )
            return None if row is None else _snapshot(row)

    async def latest_live_request(self) -> LiveManualRequest | None:
        """Return the newest durable live manual request for status reporting.

        Returns:
            Detached snapshot of the latest live request, or None.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            row = await latest_request_for_mode(session, "live")
            return None if row is None else _snapshot(row)

    async def list_active_live_requests(
        self, wallet_public_id: str, environment: KeeperRequestEnvironment | None = None
    ) -> tuple[LiveManualRequest, ...]:
        """Return active live manual requests owned by one wallet and environment.

        Args:
            wallet_public_id: Local wallet UUID owned by the keeper.
            environment: Explicit venue environment, or None for all of them.

        Returns:
            Tuple of detached active request snapshots, oldest first.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            rows = await list_active_wallet_requests(session, wallet_public_id, environment, "live")
            return tuple(_snapshot(row) for row in rows)

    async def latest_live_close_times(
        self,
        wallet_public_id: str,
        *,
        native_account_id: str | None = None,
        environment: KeeperRequestEnvironment | None = None,
    ) -> dict[str, datetime]:
        """Return the latest non-refused live close timestamp per contract for an account.

        Args:
            wallet_public_id: Local wallet UUID owned by the keeper.
            native_account_id: Optional verified native Kraken Futures account UID filter.
            environment: Optional explicit venue environment filter.

        Returns:
            Mapping from contract symbol to the newest aware UTC close click time.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            return await latest_wallet_close_times(
                session,
                wallet_public_id,
                "live",
                native_account_id=native_account_id,
                environment=environment,
            )

    async def claim_live_request(
        self,
        slot: KeeperAccountSlot,
        wallet_public_id: str,
        *,
        now: datetime | None = None,
    ) -> LiveManualRequest | None:
        """Claim the next waiting live manual request for ``wallet_public_id`` in ``slot``.

        Args:
            slot: Stable native-account concurrency slot.
            wallet_public_id: Local wallet UUID owned by the claiming keeper.
            now: Optional explicit aware UTC timestamp.

        Returns:
            Detached snapshot of the claimed request, or None when nothing waits.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            row = await claim_next_request(
                session, slot, wallet_public_id=wallet_public_id, now=now
            )
            await session.commit()
            return None if row is None else _snapshot(row)

    async def mark_live_open(
        self, public_id: str, *, now: datetime | None = None
    ) -> LiveManualRequest:
        """Mark a bound live manual open request ``open`` and commit.

        Args:
            public_id: Durable open request UUID.
            now: Optional explicit aware UTC timestamp.

        Returns:
            Updated detached snapshot.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            row = await mark_request_open(session, public_id, now=now)
            await session.commit()
            return _snapshot(row)

    async def mark_live_closing(self, public_id: str) -> LiveManualRequest:
        """Mark a live close child (and parent) or auto-closing open parent ``closing``.

        Args:
            public_id: Durable close or open request UUID.

        Returns:
            Updated detached snapshot.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            row = await mark_request_closing(session, public_id)
            await session.commit()
            return _snapshot(row)

    async def mark_live_venue_unknown(self, public_id: str) -> LiveManualRequest:
        """Mark an in-flight live manual request ``venue_unknown`` and commit.

        Args:
            public_id: Durable open or closing close request UUID.

        Returns:
            Updated detached snapshot.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            row = await mark_request_venue_unknown(session, public_id)
            await session.commit()
            return _snapshot(row)

    async def mark_live_closed(
        self, public_id: str, *, now: datetime | None = None
    ) -> LiveManualRequest:
        """Mark a finished live manual round or child close ``closed`` and commit.

        Args:
            public_id: Durable close or open request UUID.
            now: Optional explicit aware UTC timestamp.

        Returns:
            Updated detached snapshot.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            row = await mark_request_closed(session, public_id, now=now)
            await session.commit()
            return _snapshot(row)

    async def mark_live_refused(
        self, public_id: str, refusal_code: str, *, now: datetime | None = None
    ) -> LiveManualRequest:
        """Mark a pre-send live manual request terminally ``refused`` and commit.

        Args:
            public_id: Durable pre-send request UUID.
            refusal_code: Stable machine-readable refusal reason.
            now: Optional explicit aware UTC timestamp.

        Returns:
            Updated detached snapshot.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            row = await mark_request_refused(session, public_id, refusal_code, now=now)
            await session.commit()
            return _snapshot(row)

    async def mark_live_expired(
        self, public_id: str, *, now: datetime | None = None
    ) -> LiveManualRequest:
        """Mark an overdue unbound live manual open ``expired`` and commit.

        Args:
            public_id: Durable unbound open request UUID.
            now: Optional explicit aware UTC timestamp.

        Returns:
            Updated detached snapshot.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            row = await mark_request_expired(session, public_id, now=now)
            await session.commit()
            return _snapshot(row)

    async def settle_live_open_no_execution(
        self,
        public_id: str,
        evidence: ConclusiveNoExecutionEvidence,
        *,
        now: datetime | None = None,
    ) -> LiveManualRequest:
        """Settle a bound live open request with conclusive negative evidence and commit.

        Args:
            public_id: Durable bound open request UUID.
            evidence: Verified conclusive no-execution proof.
            now: Optional explicit aware UTC timestamp.

        Returns:
            Updated terminal detached snapshot.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            row = await settle_sent_request_no_execution(session, public_id, evidence, now=now)
            await session.commit()
            return _snapshot(row)

    async def settle_live_unknown_opening(
        self, public_id: str, *, now: datetime | None = None
    ) -> LiveManualRequest:
        """End a request whose opening order never got an answer, once its round has ended.

        Args:
            public_id: Durable bound open request UUID.
            now: Optional explicit aware UTC timestamp.

        Returns:
            Updated terminal detached snapshot.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            row = await settle_unknown_opening(session, public_id, now=now)
            await session.commit()
            return _snapshot(row)
