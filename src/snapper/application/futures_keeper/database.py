"""The database side of the futures target keeper.

Every call ends after a few seconds. A database that hangs must not keep the loop from
closing a position in time.
"""

import asyncio
from collections.abc import Callable
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import date
from datetime import datetime
from decimal import Decimal
from typing import Final
from typing import cast
from uuid import uuid7

from sqlalchemy import ColumnElement
from sqlalchemy import Select
from sqlalchemy import and_
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.futures_keeper.settings import FUTURES_KEEPER_REHEARSAL
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_REQUEST
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_SWITCH
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_TARGETS
from snapper.application.futures_keeper.settings import KeeperInstructions
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.futures_keeper.settings import KeeperTarget
from snapper.application.futures_keeper.settings import ManualKeeperRequest
from snapper.application.futures_keeper.settings import ManualRequestAction
from snapper.application.futures_keeper.settings import read_switch
from snapper.application.services.settings import SettingsService
from snapper.application.trade.live_halt import read_fenced_live_halt
from snapper.application.trade.live_halt import read_live_halt
from snapper.config.credentials import CredentialVersion
from snapper.core.futures_keeper_requests import ACTIVE_CLOSE_STATUSES
from snapper.core.futures_keeper_requests import ACTIVE_OPEN_STATUSES
from snapper.core.futures_keeper_requests import REQUEST_CLOSE_ALREADY_ACTIVE
from snapper.core.futures_keeper_requests import REQUEST_CLOSE_TARGET_NOT_FOUND
from snapper.core.futures_keeper_requests import REQUEST_CLOSE_TARGET_NOT_OPEN
from snapper.core.futures_keeper_requests import REQUEST_IDEMPOTENCY_CONFLICT
from snapper.core.futures_keeper_requests import REQUEST_INVALID_IDENTITY
from snapper.core.futures_keeper_requests import REQUEST_INVALID_PAYLOAD
from snapper.core.futures_keeper_requests import STRATEGY_CONFLICT_REASON
from snapper.core.futures_keeper_requests import ConclusiveNoExecutionEvidence
from snapper.core.futures_keeper_requests import ConclusiveNoExecutionKind
from snapper.core.futures_keeper_requests import KeeperAccountBinding
from snapper.core.futures_keeper_requests import KeeperAccountSlot
from snapper.core.futures_keeper_requests import KeeperRequestAction
from snapper.core.futures_keeper_requests import KeeperRequestConflictError
from snapper.core.futures_keeper_requests import KeeperRequestEnvironment
from snapper.core.futures_keeper_requests import KeeperRequestStatus
from snapper.core.futures_keeper_requests import KeeperRequestStoreError
from snapper.core.futures_keeper_requests import KeeperRequestValidationError
from snapper.core.futures_keeper_requests import KeeperRoundBinding
from snapper.core.futures_keeper_requests import NewKeeperCloseRequest
from snapper.core.futures_keeper_requests import NewKeeperOpenRequest
from snapper.core.futures_keeper_requests import normalize_idempotency_key
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import SEND_WINDOW
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.json_types import JsonValue
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.live_order_risk import LIVE_TRADING_MODE
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_request_store import bind_open_round
from snapper.data.futures_keeper_request_store import claim_next_request
from snapper.data.futures_keeper_request_store import enqueue_close_request
from snapper.data.futures_keeper_request_store import enqueue_open_request
from snapper.data.futures_keeper_request_store import find_request_by_idempotency_key
from snapper.data.futures_keeper_request_store import get_request_by_id
from snapper.data.futures_keeper_request_store import mark_request_closed
from snapper.data.futures_keeper_request_store import mark_request_closing
from snapper.data.futures_keeper_request_store import mark_request_expired
from snapper.data.futures_keeper_request_store import mark_request_open
from snapper.data.futures_keeper_request_store import mark_request_refused
from snapper.data.futures_keeper_request_store import mark_request_venue_unknown
from snapper.data.futures_keeper_request_store import settle_sent_request_no_execution
from snapper.data.futures_target_keeper_store import insert_keeper_records
from snapper.data.futures_target_keeper_store import load_records
from snapper.data.futures_target_keeper_store import store_records
from snapper.data.models import Candle
from snapper.data.models import FuturesKeeperRequest
from snapper.data.models import Instrument
from snapper.data.models import NativeAccountIdentityProof
from snapper.data.models import Symbol
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.models import where_current_revision
from snapper.data.native_account_identity_store import NativeAccountIdentityBindingError
from snapper.data.native_account_identity_store import get_bound_native_account_identity
from snapper.data.repository import Repository
from snapper.data.repository import begin_scd2_write

DATABASE_PATIENCE: Final[float] = 5.0
"""Longest wait in seconds for one of the calls below."""


@dataclass(frozen=True, slots=True)
class LoadedKeeperCredential:
    """Public identity of the credential selected when the venue client was built.

    Attributes:
        revision: Exact credential revision selected by the executor, when available.
        environment: Production or demo venue selected by that credential.
    """

    revision: CredentialVersion | None
    environment: KeeperRequestEnvironment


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


def _utc_now() -> datetime:
    """Return the current UTC instant for post-lock manual claim checks."""
    return datetime.now(UTC)


def _active_live_query(
    wallet_public_id: str | None = None, instrument: str | None = None
) -> Select[FuturesKeeperRequest]:
    """Build the oldest-first query for active live rows in ``futures_keeper_requests``."""
    model = FuturesKeeperRequest
    statement = select(model).where(
        model.mode == "live",
        or_(
            and_(model.action == "open", model.status.in_(ACTIVE_OPEN_STATUSES)),
            and_(model.action == "close", model.status.in_(ACTIVE_CLOSE_STATUSES)),
        ),
    )
    if wallet_public_id is not None:
        statement = statement.where(model.wallet_public_id == wallet_public_id)
    if instrument is not None:
        statement = statement.where(model.instrument == instrument)
    return statement.order_by(model.created_at.asc(), model.public_id.asc())


def _owner_request_scope(
    binding: KeeperAccountBinding, actor_user_public_id: str
) -> tuple[ColumnElement[bool], ...]:
    """Scope browser reads to the actor's requests in the pinned wallet and account."""
    model = FuturesKeeperRequest
    return (
        model.wallet_public_id == binding.wallet_public_id,
        model.native_account_id == binding.native_account_id,
        model.environment == binding.environment,
        model.requested_by_user_public_id == actor_user_public_id,
    )


async def _require_current_live_credential(
    session: AsyncSession, binding: KeeperAccountBinding, *, pin: bool = False
) -> None:
    """Check the current credential revision and optionally hold it until commit."""
    credential = WalletCredential
    statement = (
        select(credential.id)
        .join(Wallet, Wallet.public_id == credential.wallet_public_id)
        .where(
            credential.wallet_public_id == binding.wallet_public_id,
            credential.exchange == ExchangeEnum.KRAKEN_FUTURES.value,
            credential.public_id == binding.credential_public_id,
            credential.timestamp == binding.credential_timestamp,
            where_current_revision(credential.known_to),
            where_current_revision(Wallet.known_to),
            Wallet.is_paper.is_(False),
        )
    )
    if pin:
        statement = statement.with_for_update(read=True, of=credential)
    if await session.scalar(statement) is None:
        raise KeeperRequestValidationError(
            REQUEST_INVALID_IDENTITY,
            "The live Kraken Futures credential changed since the verified identity proof",
        )


def _manual_view(row: FuturesKeeperRequest) -> ManualKeeperRequest:
    """Convert one persisted ``futures_keeper_requests`` row to a frozen view."""
    return ManualKeeperRequest(
        public_id=row.public_id,
        parent_open_public_id=row.parent_open_public_id,
        wallet_public_id=row.wallet_public_id,
        instrument=row.instrument,
        action=cast(ManualRequestAction, row.action),
        status=row.status,
        side=None if row.side is None else TradeSideEnum(row.side),
        size=None if row.size is None else Decimal(row.size),
        asked_at=row.created_at.astimezone(UTC),
        asked_by=row.requested_by_user_public_id,
        expires_at=None if row.expires_at is None else row.expires_at.astimezone(UTC),
        round_number=row.round_number,
        first_sent_client_order_id=row.first_sent_client_order_id,
        trading_day=row.trading_day,
        refusal_code=row.refusal_code,
    )


def _slot_of(row: FuturesKeeperRequest) -> KeeperAccountSlot:
    """Extract the concurrency slot from a persisted request row."""
    return KeeperAccountSlot(
        native_account_id=row.native_account_id,
        environment=cast(KeeperRequestEnvironment, row.environment),
        mode=cast(KeeperMode, row.mode),
    )


async def _manual_open_for(
    session: AsyncSession, record: KeeperRecord, request_id: str
) -> FuturesKeeperRequest | None:
    """Load a manual opening for this exact live wallet and instrument."""
    row = await get_request_by_id(session, request_id)
    if row is not None and (row.mode, row.action, row.wallet_public_id, row.instrument) == (
        "live",
        "open",
        record.order.scope.wallet_public_id,
        record.order.scope.instrument,
    ):
        return row
    return None


def _no_execution_kind(outcome: str | None) -> tuple[ConclusiveNoExecutionKind, str]:
    """Map a zero-fill round outcome to conclusive no-execution settlement terms."""
    if outcome == EXPIRED:
        return "venue_expired", "venue_expired"
    if outcome is None:
        return "venue_expired", "opening_unanswered_settled"
    return "venue_refused", f"venue_{outcome}"


async def _sync_opened_manual_request(
    session: AsyncSession,
    open_row: FuturesKeeperRequest,
    close_row: FuturesKeeperRequest | None,
    matched: KeeperRound,
    now: datetime,
) -> None:
    """Advance an opened manual request (and any child close) from current round facts."""
    if open_row.opened_at is None:
        open_row = await mark_request_open(session, open_row.public_id, now=now)
    if close_row is not None:
        if close_row.status == "queued" and (matched.closings or matched.is_over):
            claimed = await claim_next_request(session, _slot_of(close_row), now=now)
            close_row = claimed or close_row
        if matched.is_over:
            await mark_request_closed(session, close_row.public_id, now=now)
        elif matched.closings and close_row.status == "claimed":
            await mark_request_closing(session, close_row.public_id)
        return
    if matched.is_over:
        await mark_request_closed(session, open_row.public_id, now=now)
    elif matched.closings and open_row.status == "open":
        await mark_request_closing(session, open_row.public_id)


async def _sync_bound_manual_open(
    session: AsyncSession,
    open_row: FuturesKeeperRequest,
    close_row: FuturesKeeperRequest | None,
    matched: KeeperRound,
    now: datetime,
) -> None:
    """Sync one bound manual open row from its exact matching keeper round."""
    has_opened = (
        open_row.opened_at is not None
        or matched.held > 0
        or any(state.outcome == ACCEPTED for state in matched.openings)
        or any(state.executed > 0 for state in matched.closings)
    )
    if has_opened:
        await _sync_opened_manual_request(session, open_row, close_row, matched, now)
        return
    if matched.is_over:
        kind, reason = _no_execution_kind(matched.openings[0].outcome)
        claimed_floor = (open_row.claimed_at or open_row.created_at).astimezone(UTC)
        finished = (matched.finished_at or now).astimezone(UTC)
        observed_at = max(claimed_floor, min(now.astimezone(UTC), finished))
        evidence = ConclusiveNoExecutionEvidence(
            kind=kind,
            client_order_id=cast(str, open_row.first_sent_client_order_id),
            reason=reason,
            observed_at=observed_at,
        )
        await settle_sent_request_no_execution(session, open_row.public_id, evidence, now=now)
        return
    first = matched.openings[0]
    if first.outcome is None and open_row.status == "claimed" and now - first.sent_at > SEND_WINDOW:
        await mark_request_venue_unknown(session, open_row.public_id)


async def _sync_unbound_manual_open(
    session: AsyncSession,
    open_row: FuturesKeeperRequest,
    rounds: Sequence[KeeperRound],
    now: datetime,
) -> None:
    """Expire an overdue unbound open or refuse it if a strategy round took the contract."""
    if open_row.expires_at is not None and now >= open_row.expires_at.astimezone(UTC):
        await mark_request_expired(session, open_row.public_id, now=now)
        return
    created = open_row.created_at.astimezone(UTC)
    strategy_active = any(
        item.first.round_number == 0 and (not item.is_over or item.openings[0].sent_at >= created)
        for item in rounds
    )
    if strategy_active:
        await mark_request_refused(session, open_row.public_id, STRATEGY_CONFLICT_REASON, now=now)


class KeeperTables:
    """Reads and writes everything that the loop needs from the database.

    Every method raises whatever goes wrong, and ``TimeoutError`` when it takes too long.
    """

    def __init__(self, repository: Repository, settings: SettingsService) -> None:
        """Remember where to read and write.

        Args:
            repository: Database of signals, records and the stop.
            settings: Settings, always read from the database and never from the cache.
        """
        self._repository = repository
        self._settings = settings

    async def read_instructions(self) -> KeeperInstructions:
        """Read the settings of the keeper, the trading mode and the stop.

        Returns:
            What they say right now.
        """
        async with asyncio.timeout(DATABASE_PATIENCE):
            fresh = self._settings.get_setting_fresh
            return KeeperInstructions(
                switch=read_switch(await fresh(FUTURES_KEEPER_SWITCH)),
                targets=await fresh(FUTURES_KEEPER_TARGETS),
                request=await fresh(FUTURES_KEEPER_REQUEST),
                obstacle=await self._read_obstacle(),
                rehearsal=await fresh(FUTURES_KEEPER_REHEARSAL),
                manual_requests=await self._read_active_manual_requests(),
            )

    async def _read_active_manual_requests(self) -> tuple[ManualKeeperRequest, ...]:
        """Load active durable live manual requests ordered oldest first."""
        async with self._repository.session() as session:
            rows = (await session.scalars(_active_live_query())).all()
        return tuple(_manual_view(row) for row in rows)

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
        claim_clock: Callable[[], datetime] | None = None,
        loaded_credential: LoadedKeeperCredential | None = None,
    ) -> bool:
        """Commit a new live opening record while holding the stop latch steady.

        When ``manual_request_id`` is provided, atomically claims and binds the
        durable ``futures_keeper_requests`` row in the same transaction using a
        fresh post-lock clock read so an expired manual open can never leave.

        Args:
            record: The live opening order's ``sent`` record.
            manual_request_id: Durable manual open UUID when opening a manual test.
            claim_clock: Optional UTC clock read after acquiring the transaction lock.
            loaded_credential: Optional guard for the credential held by the live venue client.

        Returns:
            Whether this transaction committed the claim for a new order.

        Raises:
            ValueError: If the record is outside the live opening path.
        """
        if (record.order.scope.mode, record.order.purpose, record.event) != ("live", "open", SENT):
            raise ValueError("A live opening claim needs its sent record")
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)
            if manual_request_id is not None:
                if not await self._bind_manual_open_in_tx(
                    session, record, manual_request_id, claim_clock or _utc_now, loaded_credential
                ):
                    return False
            elif (await read_fenced_live_halt(session)).latched:
                return False
            inserted = await insert_keeper_records(session, [record])
            if inserted != 1:
                return False
            await session.commit()
        return True

    async def _bind_manual_open_in_tx(
        self,
        session: AsyncSession,
        record: KeeperRecord,
        manual_request_id: str,
        clock: Callable[[], datetime],
        loaded_credential: LoadedKeeperCredential | None,
    ) -> bool:
        """Claim and bind one manual open row to ``record`` inside the live claim tx."""
        row = await _manual_open_for(session, record, manual_request_id)
        if row is None:
            return False
        if loaded_credential is not None and not await self._manual_credential_matches(
            session, row, loaded_credential, pin=True
        ):
            return False
        if (await read_fenced_live_halt(session)).latched:
            return False
        now = clock()
        if row.expires_at is not None and now >= row.expires_at.astimezone(UTC):
            return False
        try:
            if row.status == "queued":
                claimed = await claim_next_request(session, _slot_of(row), now=now)
                if claimed is None or claimed.public_id != row.public_id:
                    return False
            binding = KeeperRoundBinding(
                trading_day=record.order.trading_day,
                round_number=record.order.round_number,
                first_sent_client_order_id=record.order.client_order_id,
            )
            await bind_open_round(session, row.public_id, binding, clock=clock)
        except KeeperRequestStoreError:
            return False
        return True

    async def manual_open_is_current(
        self,
        record: KeeperRecord,
        *,
        manual_request_id: str,
        loaded_credential: LoadedKeeperCredential,
    ) -> bool:
        """Check the durable claim and current account binding again before a live manual send.

        Args:
            record: The already committed live opening order's ``sent`` record.
            manual_request_id: Exact UUID of the claimed manual request.
            loaded_credential: The credential held by the executor's venue client.

        Returns:
            Whether the exact claim, credential, and halt state still allow the send.
        """
        order = record.order
        if (order.scope.mode, order.purpose, record.event) != ("live", "open", SENT):
            return False
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            row = await _manual_open_for(session, record, manual_request_id)
            return (
                row is not None
                and (
                    row.status,
                    row.trading_day,
                    row.round_number,
                    row.first_sent_client_order_id,
                )
                == ("claimed", order.trading_day, order.round_number, order.client_order_id)
                and await self._manual_credential_matches(session, row, loaded_credential)
                and not (await read_live_halt(session)).latched
            )

    async def _manual_credential_matches(
        self,
        session: AsyncSession,
        row: FuturesKeeperRequest,
        loaded_credential: LoadedKeeperCredential,
        *,
        pin: bool = False,
    ) -> bool:
        """Check the loaded, durable, and current credential and native identity agree."""
        loaded = loaded_credential.revision
        if loaded is None or (
            loaded.wallet_public_id,
            loaded.exchange,
            loaded.public_id,
            loaded.timestamp,
            loaded_credential.environment,
        ) != (
            row.wallet_public_id,
            ExchangeEnum.KRAKEN_FUTURES.value,
            row.credential_public_id,
            row.credential_timestamp,
            row.environment,
        ):
            return False
        try:
            binding = KeeperAccountBinding(
                wallet_public_id=row.wallet_public_id,
                native_account_id=row.native_account_id,
                environment=loaded_credential.environment,
                credential_public_id=row.credential_public_id,
                credential_timestamp=row.credential_timestamp,
                identity_proof_public_id=row.identity_proof_public_id,
                identity_proof_digest=row.identity_proof_digest,
            )
            await self._require_confirmed_binding(session, binding, pin=pin)
        except KeeperRequestStoreError:
            return False
        return True

    async def sync_manual_requests(
        self, scope: KeeperScope, rounds: Sequence[KeeperRound], now: datetime
    ) -> None:
        """Advance durable live manual requests for ``scope`` from the round facts.

        Args:
            scope: Wallet, mode, and contract being processed.
            rounds: Current keeper rounds reconstructed for ``scope``.
            now: Current UTC timestamp.
        """
        if scope.mode != "live":
            return
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)
            rows = (
                await session.scalars(_active_live_query(scope.wallet_public_id, scope.instrument))
            ).all()
            open_row = next((row for row in rows if row.action == "open"), None)
            if open_row is None:
                return
            close_row = next(
                (
                    row
                    for row in rows
                    if row.action == "close" and row.parent_open_public_id == open_row.public_id
                ),
                None,
            )
            if open_row.first_sent_client_order_id is None:
                await _sync_unbound_manual_open(session, open_row, rounds, now)
            else:
                matched = next(
                    (
                        item
                        for item in rounds
                        if item.openings[0].order.client_order_id
                        == open_row.first_sent_client_order_id
                    ),
                    None,
                )
                if matched is not None:
                    await _sync_bound_manual_open(session, open_row, close_row, matched, now)
            await session.commit()

    async def find_manual_request(
        self, actor_user_public_id: str, idempotency_key: str
    ) -> ManualKeeperRequest | None:
        """Look up a durable manual request by ``(actor, idempotency_key)``.

        Args:
            actor_user_public_id: Authenticated requesting user UUID.
            idempotency_key: Caller-supplied idempotency token.

        Returns:
            The stored manual request view, or None when absent.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            row = await find_request_by_idempotency_key(
                session, actor_user_public_id, idempotency_key
            )
        return None if row is None else _manual_view(row)

    async def get_manual_request(self, public_id: str) -> ManualKeeperRequest | None:
        """Fetch one durable manual request by UUID.

        Args:
            public_id: Durable manual request UUID.

        Returns:
            The stored manual request view, or None when absent.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            row = await get_request_by_id(session, public_id)
        return None if row is None else _manual_view(row)

    async def resolve_live_binding(
        self, *, wallet_public_id: str | None = None
    ) -> KeeperAccountBinding:
        """Resolve the live browser account and verify its current credential revision.

        Args:
            wallet_public_id: Explicit wallet UUID when more than one live wallet is configured.

        Returns:
            The binding verified against the current credential.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            binding = await self._resolve_live_binding(session, wallet_public_id)
            await _require_current_live_credential(session, binding)
        return binding

    async def _require_confirmed_binding(
        self, session: AsyncSession, binding: KeeperAccountBinding, *, pin: bool
    ) -> None:
        """Revalidate the exact verified account binding and optionally pin its credential."""
        await _require_current_live_credential(session, binding, pin=pin)
        if await self._resolve_live_binding(session, binding.wallet_public_id) != binding:
            raise KeeperRequestValidationError(
                REQUEST_INVALID_IDENTITY,
                "The live Kraken Futures identity proof changed since the preview",
            )

    async def enqueue_live_open(
        self, request: NewKeeperOpenRequest, *, now: datetime
    ) -> LiveManualRequest:
        """Commit a pinned browser opening while the credential and halt state are held.

        Args:
            request: Validated live browser request and its exact verified account binding.
            now: Current time for the request's creation and expiry.

        Returns:
            A detached snapshot of the committed or idempotently replayed request.
        """
        if request.mode != "live":
            raise KeeperRequestValidationError(REQUEST_INVALID_PAYLOAD, "A live open is required")
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)
            await self._require_confirmed_binding(session, request.binding, pin=True)
            if (await read_fenced_live_halt(session)).latched:
                raise KeeperRequestConflictError(
                    LIVE_HALT_LATCHED, "Live trading halt is currently latched"
                )
            row = await enqueue_open_request(session, request, now=now)
            snapshot = _snapshot(row)
            await session.commit()
        return snapshot

    async def enqueue_live_close(
        self, request: NewKeeperCloseRequest, *, now: datetime
    ) -> LiveManualRequest:
        """Commit a browser reduce-only request for its exact owned opening.

        Args:
            request: Validated close request bound to the owner and its exact opening.
            now: Current time for the request's creation.

        Returns:
            A detached snapshot of the committed or idempotently replayed request.
        """
        if request.mode != "live" or request.allow_operator_override:
            raise KeeperRequestValidationError(
                REQUEST_INVALID_PAYLOAD, "An owned live close is required"
            )
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)
            await self._require_confirmed_binding(session, request.binding, pin=True)
            row = await enqueue_close_request(session, request, now=now)
            snapshot = _snapshot(row)
            await session.commit()
        return snapshot

    async def find_live_request_by_idempotency_key(
        self, actor_user_public_id: str, idempotency_key: str
    ) -> LiveManualRequest | None:
        """Read an existing live request by the requesting owner and idempotency key.

        Args:
            actor_user_public_id: Authenticated requesting owner UUID.
            idempotency_key: Exact idempotency key associated with the request.

        Returns:
            The detached live request, or None if absent.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            row = await find_request_by_idempotency_key(
                session, actor_user_public_id, idempotency_key
            )
            return _snapshot(row) if row is not None and row.mode == "live" else None

    async def get_live_request(
        self, public_id: str, *, actor_user_public_id: str
    ) -> LiveManualRequest | None:
        """Read one live request for the requesting owner.

        Args:
            public_id: Durable request UUID.
            actor_user_public_id: Authenticated requesting owner UUID.

        Returns:
            The owner's detached live request, or None if absent.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            row = await get_request_by_id(
                session, public_id, actor_user_public_id=actor_user_public_id
            )
            return _snapshot(row) if row is not None and row.mode == "live" else None

    async def list_active_live_requests(
        self, binding: KeeperAccountBinding, *, actor_user_public_id: str
    ) -> tuple[LiveManualRequest, ...]:
        """Return the owner's active requests on the resolved live wallet and account.

        Args:
            binding: Verified wallet, account, and environment of the requested view.
            actor_user_public_id: Authenticated requesting owner UUID.

        Returns:
            Detached active live requests for this owner and account, oldest first.
        """
        query = _active_live_query().where(*_owner_request_scope(binding, actor_user_public_id))
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            rows = await session.scalars(query)
            return tuple(_snapshot(row) for row in rows)

    async def latest_live_request_for_wallet(
        self, binding: KeeperAccountBinding, *, actor_user_public_id: str
    ) -> LiveManualRequest | None:
        """Return the owner's latest live request on the resolved wallet and account.

        Args:
            binding: Verified wallet, account, and environment of the requested view.
            actor_user_public_id: Authenticated requesting owner UUID.

        Returns:
            The newest detached live request for this owner and account, or None.
        """
        model = FuturesKeeperRequest
        query = (
            select(model)
            .where(model.mode == "live", *_owner_request_scope(binding, actor_user_public_id))
            .order_by(model.created_at.desc(), model.public_id.desc())
            .limit(1)
        )
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            row = await session.scalar(query)
            return None if row is None else _snapshot(row)

    async def _resolve_live_binding(
        self, session: AsyncSession, wallet_public_id: str | None = None
    ) -> KeeperAccountBinding:
        """Load the already-retained live Kraken Futures identity proof without binding anew."""
        proof = NativeAccountIdentityProof
        statement = select(proof).where(
            proof.exchange == ExchangeEnum.KRAKEN_FUTURES.value,
            proof.mode == "live",
            where_current_revision(proof.known_to),
        )
        if wallet_public_id is not None:
            statement = statement.where(proof.wallet_public_id == wallet_public_id)
        rows = (
            await session.scalars(statement.order_by(proof.observed_at.desc(), proof.id.desc()))
        ).all()
        wallets = {row.wallet_public_id for row in rows}
        if not wallets:
            raise KeeperRequestValidationError(
                REQUEST_INVALID_IDENTITY,
                "no verified Kraken Futures account identity proof is stored",
            )
        if len(wallets) > 1:
            raise KeeperRequestValidationError(
                REQUEST_INVALID_IDENTITY,
                "more than one live Kraken Futures wallet has an identity proof",
            )
        latest = rows[0]
        try:
            bound = await get_bound_native_account_identity(session, latest.public_id)
        except NativeAccountIdentityBindingError as error:
            raise KeeperRequestValidationError(
                REQUEST_INVALID_IDENTITY,
                "stored Kraken Futures account identity proof is not valid",
            ) from error
        return KeeperAccountBinding.from_identity_proof(bound.public_id, bound.payload)

    @staticmethod
    async def _read_reference_price(
        session: AsyncSession, instrument: str
    ) -> tuple[Decimal, datetime] | None:
        """Read the newest stored close price for ``instrument`` without venue I/O."""
        statement = (
            select(Candle.close, Candle.open_at)
            .join(Instrument, Instrument.public_id == Candle.instrument_public_id)
            .join(Symbol, Symbol.public_id == Instrument.symbol_public_id)
            .where(
                Symbol.native_symbol == instrument,
                Instrument.exchange.in_(
                    (ExchangeEnum.KRAKEN_FUTURES.value, ExchangeEnum.PAPER.value)
                ),
                where_current_revision(Candle.known_to),
                where_current_revision(Instrument.known_to),
                where_current_revision(Symbol.known_to),
            )
            .order_by(Candle.open_at.desc(), Candle.id.desc())
            .limit(1)
        )
        row = (await session.execute(statement)).first()
        if row is None or row[0] <= 0:
            return None
        return Decimal(str(row[0])), row[1].astimezone(UTC)

    async def enqueue_manual_open(
        self,
        request: KeeperRequest,
        *,
        idempotency_key: str,
        reference_price: Decimal | None,
        now: datetime,
    ) -> ManualKeeperRequest:
        """Store one durable live manual open request or return its idempotent replay.

        Args:
            request: Validated live manual open request.
            idempotency_key: Caller-supplied idempotency token.
            reference_price: Optional USD price override; falls back to stored candles.
            now: Current UTC timestamp.

        Returns:
            The persisted or replayed manual open view.
        """
        if request.side is None or request.size is None:
            raise KeeperRequestValidationError(
                REQUEST_INVALID_PAYLOAD, "manual open request requires side and size"
            )
        key = normalize_idempotency_key(idempotency_key)
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)
            existing = await find_request_by_idempotency_key(session, request.asked_by, key)
            binding = await self._resolve_live_binding(
                session, None if existing is None else existing.wallet_public_id
            )
            if reference_price is not None:
                price, price_at = reference_price, now
            elif existing is not None and existing.reference_price is not None:
                price = Decimal(existing.reference_price)
                price_at = (existing.reference_price_at or now).astimezone(UTC)
            else:
                stored_price = await self._read_reference_price(session, request.instrument)
                if stored_price is None:
                    raise KeeperRequestValidationError(
                        REQUEST_INVALID_PAYLOAD,
                        "no stored market price found; pass --reference-price",
                    )
                price, price_at = stored_price
            open_spec = NewKeeperOpenRequest(
                binding=binding,
                requested_by_user_public_id=request.asked_by,
                mode="live",
                instrument=request.instrument,
                side=request.side,
                size=request.size,
                reference_price=price,
                reference_price_at=price_at,
                idempotency_key=key,
            )
            row = await enqueue_open_request(session, open_spec, now=now)
            await session.commit()
        return _manual_view(row)

    async def enqueue_manual_close(
        self,
        instrument: str,
        asked_by: str,
        *,
        idempotency_key: str | None,
        now: datetime,
    ) -> ManualKeeperRequest | None:
        """Enqueue a durable close for an active live manual open, or return None.

        Keyed requests (``idempotency_key is not None``) never mutate or fall
        back when durable key replay is unavailable; unkeyed ``flat`` falls
        back cleanly on ``claimed``/``venue_unknown`` opens so an emergency
        reduce-only close is never blocked.

        Args:
            instrument: Canonical contract symbol to flatten.
            asked_by: Authenticated requesting user UUID.
            idempotency_key: Optional caller-supplied idempotency token.
            now: Current UTC timestamp.

        Returns:
            The created or replayed close row, a cancelled/closing open row, or None.
        """
        key = None if idempotency_key is None else normalize_idempotency_key(idempotency_key)
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)
            if key is not None:
                existing = await find_request_by_idempotency_key(session, asked_by, key)
                if existing is not None:
                    if existing.action != "close" or existing.instrument != instrument:
                        raise KeeperRequestConflictError(
                            REQUEST_IDEMPOTENCY_CONFLICT,
                            "idempotency_key was already used for another request",
                        )
                    return _manual_view(existing)
            open_row = await self._active_manual_open_row(session, instrument)
            if open_row is None:
                if key is not None:
                    raise KeeperRequestConflictError(
                        REQUEST_CLOSE_TARGET_NOT_FOUND,
                        "idempotent close requires an active open manual request",
                    )
                return None
            return await self._handle_active_open_close(
                session, open_row, asked_by, idempotency_key=key, now=now
            )

    @staticmethod
    async def _active_manual_open_row(
        session: AsyncSession, instrument: str
    ) -> FuturesKeeperRequest | None:
        """Load the oldest active live manual open row for ``instrument``."""
        return await session.scalar(
            select(FuturesKeeperRequest)
            .where(
                FuturesKeeperRequest.mode == "live",
                FuturesKeeperRequest.instrument == instrument,
                FuturesKeeperRequest.action == "open",
                FuturesKeeperRequest.status.in_(ACTIVE_OPEN_STATUSES),
            )
            .order_by(FuturesKeeperRequest.created_at.asc(), FuturesKeeperRequest.public_id.asc())
            .limit(1)
        )

    async def _handle_active_open_close(
        self,
        session: AsyncSession,
        open_row: FuturesKeeperRequest,
        asked_by: str,
        *,
        idempotency_key: str | None,
        now: datetime,
    ) -> ManualKeeperRequest | None:
        """Cancel a queued unkeyed open, fall back on unanswered unkeyed opens, or enqueue close."""
        if open_row.status == "queued":
            if idempotency_key is not None:
                raise KeeperRequestConflictError(
                    REQUEST_CLOSE_TARGET_NOT_OPEN,
                    "queued manual open cannot record a durable close key; "
                    "retry flat without --idempotency-key to cancel",
                )
            refused = await mark_request_refused(
                session, open_row.public_id, "operator_cancelled", now=now
            )
            await session.commit()
            return _manual_view(refused)
        if open_row.status == "closing":
            if idempotency_key is not None:
                raise KeeperRequestConflictError(
                    REQUEST_CLOSE_TARGET_NOT_OPEN,
                    "manual position is already closing; "
                    "retry flat without --idempotency-key to wait",
                )
            return _manual_view(open_row)
        if open_row.status != "open":
            if idempotency_key is not None:
                raise KeeperRequestConflictError(
                    REQUEST_CLOSE_TARGET_NOT_OPEN,
                    "manual opening order is still unanswered; "
                    "retry flat without --idempotency-key to send a reduce-only close",
                )
            return None
        binding = await self._resolve_live_binding(session, open_row.wallet_public_id)
        close_spec = NewKeeperCloseRequest(
            binding=binding,
            requested_by_user_public_id=asked_by,
            mode="live",
            parent_open_public_id=open_row.public_id,
            idempotency_key=str(uuid7()) if idempotency_key is None else idempotency_key,
            allow_operator_override=True,
        )
        try:
            row = await enqueue_close_request(session, close_spec, now=now)
        except KeeperRequestConflictError as error:
            if idempotency_key is None and error.code == REQUEST_CLOSE_ALREADY_ACTIVE:
                return None
            raise
        await session.commit()
        return _manual_view(row)

    async def save_request(self, request: KeeperRequest) -> None:
        """Store what an operator asks for. It replaces the last request for the same mode.

        Args:
            request: The new request.
        """
        async with asyncio.timeout(DATABASE_PATIENCE):
            await self._settings.update_setting(
                FUTURES_KEEPER_REQUEST if request.mode == "live" else FUTURES_KEEPER_REHEARSAL,
                request.document,
                updated_by=request.asked_by,
            )

    async def save_request_if_newer(self, request: KeeperRequest) -> bool:
        """Atomically store a live request only when no equal-or-newer request is stored.

        Args:
            request: The live request to store if its ``asked_at`` advances the setting.

        Returns:
            ``True`` when stored, ``False`` when an equal or newer request was preserved.
        """
        async with asyncio.timeout(DATABASE_PATIENCE):
            return await self._settings.save_futures_keeper_request_if_newer(
                request.document, updated_by=request.asked_by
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
