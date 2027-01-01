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
from datetime import timedelta
from decimal import Decimal
from typing import Final
from typing import cast
from uuid import UUID
from uuid import uuid7

from loguru import logger
from sqlalchemy import ColumnElement
from sqlalchemy import Select
from sqlalchemy import and_
from sqlalchemy import case
from sqlalchemy import false
from sqlalchemy import func
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.futures_keeper.settings import FUTURES_KEEPER_OWNER_WEB_ENABLED
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_REHEARSAL
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_REQUEST
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_SWITCH
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_TARGETS
from snapper.application.futures_keeper.settings import KeeperInstructions
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.futures_keeper.settings import KeeperTarget
from snapper.application.futures_keeper.settings import ManualKeeperRequest
from snapper.application.futures_keeper.settings import ManualRequestAction
from snapper.application.futures_keeper.settings import is_owner_web_enabled
from snapper.application.futures_keeper.settings import read_switch
from snapper.application.pricing.usd_converter import PriceUnavailableError
from snapper.application.pricing.usd_converter import stored_usd_fx_rate
from snapper.application.services.settings import SettingsService
from snapper.application.trade.live_halt import read_fenced_live_halt
from snapper.application.trade.live_halt import read_live_halt
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.permissions import get_effective_permissions
from snapper.auth.domain.roles import UserRole
from snapper.core.execution_route_authority import ExecutionClientSelection
from snapper.core.futures_keeper_loss import settled_keeper_result
from snapper.core.futures_keeper_requests import ACTIVE_CLOSE_STATUSES
from snapper.core.futures_keeper_requests import ACTIVE_OPEN_STATUSES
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
from snapper.core.futures_target_keeper import NEWS_TIME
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
from snapper.data.futures_keeper_loss_store import KeeperLossObservation
from snapper.data.futures_keeper_loss_store import KeeperLossReset
from snapper.data.futures_keeper_loss_store import KeeperLossResetError
from snapper.data.futures_keeper_loss_store import KeeperLossResetRequest
from snapper.data.futures_keeper_loss_store import KeeperLossState
from snapper.data.futures_keeper_loss_store import KeeperLossTrip
from snapper.data.futures_keeper_loss_store import accept_keeper_loss_rounds
from snapper.data.futures_keeper_loss_store import accepted_keeper_loss_rounds
from snapper.data.futures_keeper_loss_store import insert_keeper_loss_trip
from snapper.data.futures_keeper_loss_store import lock_keeper_loss_scope
from snapper.data.futures_keeper_loss_store import read_keeper_account_digest
from snapper.data.futures_keeper_loss_store import read_keeper_loss_state
from snapper.data.futures_keeper_loss_store import record_keeper_loss_rounds
from snapper.data.futures_keeper_loss_store import store_keeper_loss_reset
from snapper.data.futures_keeper_loss_store import write_keeper_foreign_position
from snapper.data.futures_keeper_loss_store import write_keeper_loss_unknown
from snapper.data.futures_keeper_request_store import bind_open_round
from snapper.data.futures_keeper_request_store import claim_next_request
from snapper.data.futures_keeper_request_store import enqueue_close_request
from snapper.data.futures_keeper_request_store import enqueue_open_request
from snapper.data.futures_keeper_request_store import find_request_by_idempotency_key
from snapper.data.futures_keeper_request_store import get_request_by_id
from snapper.data.futures_keeper_request_store import idempotency_key_is_unused
from snapper.data.futures_keeper_request_store import mark_request_closed
from snapper.data.futures_keeper_request_store import mark_request_closing
from snapper.data.futures_keeper_request_store import mark_request_expired
from snapper.data.futures_keeper_request_store import mark_request_open
from snapper.data.futures_keeper_request_store import mark_request_refused
from snapper.data.futures_keeper_request_store import mark_request_venue_unknown
from snapper.data.futures_keeper_request_store import record_close_binding_status
from snapper.data.futures_keeper_request_store import settle_sent_request_no_execution
from snapper.data.futures_target_keeper_store import insert_keeper_records
from snapper.data.futures_target_keeper_store import load_keeper_scope_rounds
from snapper.data.futures_target_keeper_store import load_records
from snapper.data.futures_target_keeper_store import lock_keeper_journal
from snapper.data.futures_target_keeper_store import store_records
from snapper.data.models import AiDelegate
from snapper.data.models import Candle
from snapper.data.models import FuturesKeeperRequest
from snapper.data.models import Instrument
from snapper.data.models import NativeAccountIdentityProof
from snapper.data.models import Setting
from snapper.data.models import Symbol
from snapper.data.models import User
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.models import where_current_revision
from snapper.data.native_account_identity_store import NativeAccountIdentityBindingError
from snapper.data.native_account_identity_store import get_bound_native_account_identity
from snapper.data.repository import Repository
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import close_and_insert
from snapper.data.repository import where_open_setting

__all__ = [
    "DATABASE_PATIENCE",
    "KeeperLossReset",
    "KeeperLossResetError",
    "KeeperLossState",
    "KeeperLossTrip",
    "KeeperTables",
]

DATABASE_PATIENCE: Final[float] = 5.0
"""Longest wait in seconds for one of the calls below."""

_MANUAL_REFERENCE_MAX_AGE: Final = timedelta(hours=48)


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
        close_blocked: Whether the keeper could not verify the account for a close.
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
    close_blocked: bool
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
        close_blocked=row.close_blocked,
        created_at=row.created_at.astimezone(UTC),
        expires_at=None if row.expires_at is None else row.expires_at.astimezone(UTC),
        claimed_at=None if row.claimed_at is None else row.claimed_at.astimezone(UTC),
        opened_at=None if row.opened_at is None else row.opened_at.astimezone(UTC),
        resolved_at=None if row.resolved_at is None else row.resolved_at.astimezone(UTC),
    )


def current_user_can_operate_keeper(user: User | None) -> bool:
    """Check that the current active user still has the owner keeper capability."""
    if user is None or not user.is_active:
        return False
    try:
        role = UserRole(user.role)
    except ValueError:
        return False
    return Permission.OPERATE_FUTURES_KEEPER_LIVE in get_effective_permissions(role)


async def _owner_still_active(session: AsyncSession, actor: str) -> bool:
    """Check the current human owner authority on fresh database rows."""
    user = await session.scalar(
        select(User).where(User.public_id == actor, where_current_revision(User.known_to))
    )
    return current_user_can_operate_keeper(user) and not await session.scalar(
        select(AiDelegate.public_id).where(AiDelegate.user_public_id == actor)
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


def _owner_request_scope(
    wallet_public_id: str | None, actor_user_public_id: str
) -> tuple[ColumnElement[bool], ...]:
    """Scope browser reads to their owner and an explicitly selected wallet."""
    row = FuturesKeeperRequest
    owner = row.requested_by_user_public_id == actor_user_public_id
    return (
        (owner,) if wallet_public_id is None else (owner, row.wallet_public_id == wallet_public_id)
    )


def _utc_now() -> datetime:
    """Return the current UTC instant for post-lock manual claim checks."""
    return datetime.now(UTC)


async def _read_input[T](read: Awaitable[T]) -> T | Exception:
    """Bound each read and retain ordinary failures while propagating cancellation."""
    try:
        async with asyncio.timeout(DATABASE_PATIENCE):
            return await read
    except Exception as error:
        return error


def _readable[T](result: T | Exception, default: T) -> T:
    """Keep the other instructions usable after one read fails."""
    return default if isinstance(result, Exception) else result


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
        refusal_code=row.refusal_code,
        close_blocked=row.close_blocked,
        reference_price_at=row.reference_price_at,
        trading_day=row.trading_day,
        native_account_id=row.native_account_id,
        environment=cast(KeeperRequestEnvironment, row.environment),
        browser_open=row.browser_open,
    )


def _slot_of(row: FuturesKeeperRequest) -> KeeperAccountSlot:
    """Extract the concurrency slot from a persisted request row."""
    return KeeperAccountSlot(
        native_account_id=row.native_account_id,
        environment=cast(KeeperRequestEnvironment, row.environment),
        mode=cast(KeeperMode, row.mode),
    )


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


async def _lock_keeper_switch(session: AsyncSession) -> Setting | None:
    """Lock the active setting version while the scoped decision is made."""
    query = select(Setting).where(*where_open_setting(FUTURES_KEEPER_SWITCH)).with_for_update()
    return await session.scalar(query)


async def _require_loss_reset_switch_off(session: AsyncSession, mode: KeeperMode) -> None:
    """Hold the active switch version while verifying that the selected mode is off."""
    row = await _lock_keeper_switch(session)
    if row is None or row.is_encrypted or row.value not in {"off", "on", "dry_run"}:
        raise KeeperLossResetError(
            "Set the keeper switch explicitly before resetting the loss guard"
        )
    if row.value == ("on" if mode == "live" else "dry_run"):
        raise KeeperLossResetError(
            "Switch the selected keeper mode off before resetting its loss guard"
        )


async def _lock_loss_reset(session: AsyncSession, wallet: str, mode: KeeperMode) -> None:
    """Take the scope before the journal, as opening claims do, and fail fast if busy."""
    postgres = session.get_bind().dialect.name == "postgresql"
    if postgres:
        await session.execute(text("SET LOCAL lock_timeout = '1s'"))
    try:
        await lock_keeper_loss_scope(session, wallet, mode)
        await _require_loss_reset_switch_off(session, mode)
        if postgres:
            await lock_keeper_journal(session, "SHARE")
    except DBAPIError as error:
        if getattr(error.orig, "sqlstate", None) != "55P03":
            raise
        raise KeeperLossResetError(
            "The keeper journal or guard is busy. Retry the reset"
        ) from error


def _settled_for_loss_reset(item: KeeperRound, mode: KeeperMode, now: datetime) -> bool:
    """Refuse unfinished rounds or uncertain live orders outside the audited P&L exception."""
    if not item.is_over or (item.finished_at is not None and item.finished_at > now):
        return False
    if item.has_unknown_result or mode == "dry_run":
        return True
    recent = item.finished_at is None or now - item.finished_at < NEWS_TIME
    orders = (*item.openings, *item.closings) if recent else item.openings
    return all(state.outcome is not None or state.executed == state.size for state in orders)


def _require_expected_loss_trip(
    state: KeeperLossState, request: KeeperLossResetRequest, now: datetime
) -> None:
    """Check that the operator names the current trip or exact unknown finished rounds."""
    trip = state.trip
    if trip is None:
        if request.expected_trip_at is not None or not request.accept_unknown_rounds:
            raise KeeperLossResetError("The selected keeper scope has no active loss trip")
        return
    if request.expected_trip_at != trip.tripped_at:
        raise KeeperLossResetError("The expected keeper loss trip is no longer active")
    if now <= trip.tripped_at:
        raise KeeperLossResetError("The reset clock must be later than the keeper loss trip")


async def _loss_reset_baseline(
    session: AsyncSession,
    rounds: Sequence[KeeperRound],
    state: KeeperLossState,
    accepted: set[str],
    now: datetime,
) -> Decimal:
    """Rebase a named trip on settled outcomes and explicitly audited missing rounds.

    Raises:
        KeeperLossResetError: If the round journal is unsettled or the selection is stale.
    """
    unknown = {item.first.client_order_id for item in rounds if item.has_unknown_result}
    if not accepted <= unknown:
        raise KeeperLossResetError("A selected finished round no longer has unknown P&L")
    if state.trip is None:
        return state.baseline_usd
    prior = await accepted_keeper_loss_rounds(
        session, state.trip.wallet_public_id, state.trip.mode, unknown
    )
    accepted = accepted | prior
    baseline = settled_keeper_result(rounds, dict.fromkeys(accepted, Decimal(0)))
    if baseline is None or not all(
        _settled_for_loss_reset(item, state.trip.mode, now) for item in rounds
    ):
        raise KeeperLossResetError("The keeper scope still has an unresolved round or order")
    return baseline


class KeeperTables:
    """Reads and writes everything that the loop needs from the database.

    Every method raises whatever goes wrong, and ``TimeoutError`` when it takes too long.
    """

    def __init__(
        self,
        repository: Repository,
        settings: SettingsService,
        *,
        selection: ExecutionClientSelection | None = None,
    ) -> None:
        """Remember where to read and write.

        Args:
            repository: Database of signals, records and the stop.
            settings: Settings, always read from the database and never from the cache.
            selection: Exact credential revision whose existing startup proof may bind live risk.
        """
        self._repository = repository
        self._settings = settings
        self._selection = selection

    async def read_instructions(self) -> KeeperInstructions:
        """Read the settings of the keeper, the trading mode and the stop.

        Returns:
            What they say right now.

        Raises:
            Exception: All settings reads failed and no readable manual request is available.
        """
        fresh = self._settings.get_setting_fresh
        switch, targets, request, rehearsal, obstacle, (manual, cutoffs) = await asyncio.gather(
            _read_input(fresh(FUTURES_KEEPER_SWITCH)),
            _read_input(fresh(FUTURES_KEEPER_TARGETS)),
            _read_input(fresh(FUTURES_KEEPER_REQUEST)),
            _read_input(fresh(FUTURES_KEEPER_REHEARSAL)),
            _read_input(self._read_obstacle()),
            asyncio.gather(
                _read_input(self._read_active_manual_requests()),
                _read_input(self._read_durable_flat_cutoffs()),
            ),
        )
        manual_requests, bad_rows = _readable(manual, ((), False))
        failures = [
            type(result).__name__
            for result in (switch, targets, request, rehearsal, obstacle, manual, cutoffs)
            if isinstance(result, Exception)
        ]
        if (
            isinstance(switch, Exception)
            and not manual_requests
            and all(isinstance(result, Exception) for result in (targets, request, rehearsal))
        ):
            raise switch
        if failures:
            logger.warning("Futures keeper: instruction reads failed: {}", ", ".join(failures))
        return KeeperInstructions(
            switch=read_switch(_readable(switch, None)),
            targets=_readable(targets, None),
            request=_readable(request, None),
            obstacle=_readable(obstacle, None),
            rehearsal=_readable(rehearsal, None),
            manual_requests=manual_requests,
            input_unreadable=bad_rows or bool(failures),
            flat_cutoffs=_readable(cutoffs, {}),
        )

    async def _read_durable_flat_cutoffs(self) -> dict[KeeperScope, datetime]:
        """Recover the last flat from accepted close rows and recorded cancellations."""
        row = FuturesKeeperRequest
        cancelled = and_(
            row.action == "open",
            row.status == "refused",
            row.refusal_code == "operator_cancelled",
        )
        cutoff = func.max(case((row.action == "close", row.created_at), else_=row.resolved_at))
        query = (
            select(row.wallet_public_id, row.instrument, cutoff)
            .where(row.mode == "live", or_(row.action == "close", cancelled))
            .group_by(row.wallet_public_id, row.instrument)
        )
        async with self._repository.session() as session:
            results = await session.execute(query)
        return {KeeperScope(wallet, "live", instrument): at for wallet, instrument, at in results}

    async def _read_active_manual_requests(self) -> tuple[tuple[ManualKeeperRequest, ...], bool]:
        """Retain usable manual rows and flag damaged rows as an opening obstacle."""
        async with self._repository.session() as session:
            rows = (await session.scalars(_active_live_query())).all()
        requests = []
        bad_rows = False
        for row in rows:
            try:
                manual = _manual_view(row)
                manual.to_keeper_request()
            except (ValueError, ArithmeticError, TypeError) as error:
                logger.warning(
                    "Futures keeper: manual request could not be read: {}", type(error).__name__
                )
                bad_rows = True
            else:
                requests.append(manual)
        return tuple(requests), bad_rows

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

    async def read_loss_usd_rate(self, now: datetime) -> Decimal | None:
        """Read a usable stored EUR/USD rate, without opening a market-data connection.

        Args:
            now: Time at which the keeper needs the USD rate.

        Returns:
            USD per EUR, or None when expected evidence is unavailable.
        """
        async with asyncio.timeout(DATABASE_PATIENCE):
            try:
                return await stored_usd_fx_rate(self._repository, "EUR", now)
            except PriceUnavailableError:
                return None

    async def active_keeper_wallets(self, now: datetime) -> tuple[str, ...]:
        """Read identities with active Kraken Futures credentials.

        Args:
            now: Credential active-version read time.

        Returns:
            Sorted distinct wallet IDs eligible for a futures keeper process.
        """
        async with asyncio.timeout(DATABASE_PATIENCE):
            credentials = await self._repository.list_active_wallet_credentials(now)
        return tuple(
            sorted(
                {
                    row["wallet_public_id"]
                    for row in credentials
                    if row["exchange"] == ExchangeEnum.KRAKEN_FUTURES
                }
            )
        )

    async def read_account_digest(self) -> str | None:
        """Read the account and environment bound to the executor's actual public selection.

        Returns:
            A stable opaque digest, or None without a retained proof.
        """
        if self._selection is None:
            return None
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            return await read_keeper_account_digest(session, self._selection)

    async def note_startup_account_mismatch(self, now: datetime) -> None:
        """Keep owner notification available when native startup rejects the replacement account.

        Args:
            now: Time at which the startup attempt failed.
        """
        selection = self._selection
        if selection is None:
            return
        digest = await self.read_account_digest()
        if digest is None:
            return
        for mode in ("live", "dry_run"):
            await self._note_account_mismatch(selection.wallet_public_id, mode, digest, now)

    async def _note_account_mismatch(
        self, wallet: str, mode: KeeperMode, digest: str, now: datetime
    ) -> None:
        """Compare startup evidence with the durable guard under its normal write fence."""
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)
            await lock_keeper_loss_scope(session, wallet, mode)
            state = await read_keeper_loss_state(session, wallet, mode)
            if state.account_digest is not None and state.account_digest != digest:
                await write_keeper_loss_unknown(session, wallet, mode, now, account_mismatch=True)
                await session.commit()

    async def record_loss_rounds(self, observation: KeeperLossObservation) -> dict[str, Decimal]:
        """Persist last attributable open losses and return accounted unknown outcomes.

        Args:
            observation: Proven open losses and IDs of finished rounds with missing results.

        Returns:
            Last attributable losses or audited zeroes keyed by round ID.
        """
        if not observation.open_losses and not observation.unknown_rounds:
            return {}
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)
            await lock_keeper_loss_scope(session, observation.wallet_public_id, observation.mode)
            found = await record_keeper_loss_rounds(session, observation)
            await session.commit()
        return found

    async def read_loss_state(self, wallet_public_id: str, mode: KeeperMode) -> KeeperLossState:
        """Read the actual loss trip, distinguishing a clear scope from an unreadable one.

        Args:
            wallet_public_id: The wallet whose loss budget applies.
            mode: Keeper mode, either live or dry run.

        Returns:
            The scoped trip, or an explicit clear state from a successful read.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            return await read_keeper_loss_state(session, wallet_public_id, mode)

    async def trip_loss(
        self, trip: KeeperLossTrip, *, observed_reset_at: datetime | None = None
    ) -> KeeperLossTrip:
        """Keep the first scoped loss trip without changing any switch.

        Args:
            trip: The loss threshold crossing observed by the keeper.
            observed_reset_at: Reset that established the baseline used for the loss observations.

        Returns:
            The first trip recorded for the wallet and mode.

        Raises:
            KeeperLossResetError: If a new trip uses a baseline superseded by a reset.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)
            await lock_keeper_loss_scope(session, trip.wallet_public_id, trip.mode)
            stored = await insert_keeper_loss_trip(
                session, trip, observed_reset_at=observed_reset_at
            )
            await session.commit()
        return stored

    async def reset_loss(
        self,
        wallet_public_id: str,
        mode: KeeperMode,
        request: KeeperLossResetRequest,
        *,
        now: datetime,
    ) -> KeeperLossReset:
        """Reset the named trip or accept exact finished rounds while the selected mode is off.

        Args:
            wallet_public_id: Wallet whose scope is being reset.
            mode: Disabled keeper mode being reset.
            request: Exact trip, optional finished rounds, actor and reason.
            now: Time of the operator's reset.

        Returns:
            The audited reset and its effective settled baseline.

        Raises:
            KeeperLossResetError: If the reset lacks evidence or the scope is not safe.
        """
        reason = request.reason.strip()
        if not reason or now.utcoffset() is None:
            raise KeeperLossResetError("A keeper loss reset requires a reason and an aware clock")
        try:
            wallet = str(UUID(wallet_public_id))
            operator = str(UUID(request.operator_public_id))
            accepted = {str(UUID(round_id)) for round_id in request.accept_unknown_rounds}
        except ValueError as exc:
            raise KeeperLossResetError("A keeper loss reset requires valid public IDs") from exc
        reset_at = now.astimezone(UTC)
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)
            await _lock_loss_reset(session, wallet, mode)
            state = await read_keeper_loss_state(session, wallet, mode)
            _require_expected_loss_trip(state, request, reset_at)
            rounds = await load_keeper_scope_rounds(session, wallet, mode)
            baseline = await _loss_reset_baseline(session, rounds, state, accepted, reset_at)
            reset = KeeperLossReset(
                wallet, mode, request.expected_trip_at, reset_at, operator, reason, baseline
            )
            if accepted:
                await accept_keeper_loss_rounds(session, reset, accepted)
            if state.trip is not None:
                await store_keeper_loss_reset(session, reset)
            await write_keeper_loss_unknown(session, wallet, mode, None)
            await session.commit()
        return reset

    async def set_loss_unknown(
        self,
        wallet_public_id: str,
        mode: KeeperMode,
        since: datetime | None,
        *,
        account_mismatch: bool = False,
    ) -> bool:
        """Persist the first unreadable-risk observation or clear it after recovery.

        Args:
            wallet_public_id: The wallet whose loss result is being observed.
            mode: Keeper mode, either live or dry run.
            since: First unreadable observation, or None after a verified recovery.
            account_mismatch: Whether the account-binding failure needs a page at once.

        Returns:
            Whether the persisted interval actually changed.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)
            await lock_keeper_loss_scope(session, wallet_public_id, mode)
            changed = await write_keeper_loss_unknown(
                session, wallet_public_id, mode, since, account_mismatch=account_mismatch
            )
            await session.commit()
        return changed

    async def set_foreign_position(
        self, wallet_public_id: str, observed_at: datetime, *, present: bool
    ) -> bool:
        """Store or clear a live outside-position episode under the opening claim fence.

        Args:
            wallet_public_id: Wallet whose live venue position is being observed.
            observed_at: Time of the outside or fully attributable observation.
            present: Whether the observation contained an outside position.

        Returns:
            True when the observation was committed.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)
            await lock_keeper_loss_scope(session, wallet_public_id, "live")
            await write_keeper_foreign_position(
                session, wallet_public_id, observed_at, present=present
            )
            await session.commit()
        return True

    async def turn_off_for_loss(self, trip: KeeperLossTrip) -> bool:
        """Switch off live mode only while the exact live trip is still active.

        Args:
            trip: Loss episode that asks to turn live mode off.

        Returns:
            Whether the transaction switched live mode off.
        """
        if trip.mode != "live":
            return False
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)
            await lock_keeper_loss_scope(session, trip.wallet_public_id, trip.mode)
            state = await read_keeper_loss_state(session, trip.wallet_public_id, trip.mode)
            if state.trip != trip:
                return False
            switch = await _lock_keeper_switch(session)
            if switch is None or switch.is_encrypted or switch.value != "on":
                return False
            await close_and_insert(
                session,
                Setting,
                [Setting.key == FUTURES_KEEPER_SWITCH],
                {
                    "key": FUTURES_KEEPER_SWITCH,
                    "value": "off",
                    "category": switch.category,
                    "description": switch.description,
                    "is_encrypted": False,
                    "updated_by": "futures_keeper",
                    "session_id": str(uuid7()),
                    "sequence_id": 1,
                },
                datetime.now(UTC),
            )
            await session.commit()
            return True

    async def claim_live_opening(
        self,
        record: KeeperRecord,
        *,
        manual_request_id: str | None = None,
        claim_clock: Callable[[], datetime] | None = None,
    ) -> bool:
        """Commit a live opening under both stops and bind its manual request atomically.

        Args:
            record: The live opening order's sent record.
            manual_request_id: Durable request ID for a manual test.
            claim_clock: UTC clock read after taking the opening fences.

        Returns:
            Whether the transaction committed a new order claim.
        """
        return await self._claim_opening(
            record, "live", manual_request_id=manual_request_id, claim_clock=claim_clock
        )

    async def claim_rehearsal_opening(self, record: KeeperRecord) -> bool:
        """Commit a rehearsal opening while holding the scoped stop steady.

        Args:
            record: The dry-run opening order's sent record.

        Returns:
            Whether the transaction committed a new order claim.
        """
        return await self._claim_opening(record, "dry_run")

    async def _claim_opening(
        self,
        record: KeeperRecord,
        mode: KeeperMode,
        *,
        manual_request_id: str | None = None,
        claim_clock: Callable[[], datetime] | None = None,
    ) -> bool:
        """Serialize opening against a loss trip without fencing closes.

        Args:
            record: The opening order's sent record.
            mode: The mode admitted by the caller.
            manual_request_id: Durable request ID for a manual test.
            claim_clock: UTC clock read after taking the opening fences.

        Returns:
            Whether the transaction committed a new order claim.

        Raises:
            ValueError: If the record is outside the requested opening path.
        """
        scope = record.order.scope
        if (scope.mode, record.order.purpose, record.event) != (mode, "open", SENT):
            raise ValueError(f"A {mode} opening claim needs its sent record")
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)
            if mode == "live" and (await read_fenced_live_halt(session)).latched:
                return False
            await lock_keeper_loss_scope(session, scope.wallet_public_id, mode)
            loss = await read_keeper_loss_state(session, scope.wallet_public_id, mode)
            if loss.trip is not None or loss.foreign_position_since is not None:
                return False
            if manual_request_id is not None:
                claim_now = (claim_clock or _utc_now)()
                if not await self._bind_manual_open_in_tx(
                    session, record, manual_request_id, now=claim_now
                ):
                    return False
            inserted = await insert_keeper_records(session, [record])
            if inserted != 1:
                return False
            await session.commit()
        return True

    @staticmethod
    async def _bind_manual_open_in_tx(
        session: AsyncSession,
        record: KeeperRecord,
        manual_request_id: str,
        *,
        now: datetime,
    ) -> bool:
        """Claim and bind one manual open row to ``record`` inside the live claim tx."""
        row = await get_request_by_id(session, manual_request_id)
        if (
            row is None
            or row.action != "open"
            or row.mode != "live"
            or row.wallet_public_id != record.order.scope.wallet_public_id
            or row.instrument != record.order.scope.instrument
            or (row.expires_at is not None and now >= row.expires_at.astimezone(UTC))
        ):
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
            await bind_open_round(session, row.public_id, binding, now=now)
        except KeeperRequestStoreError:
            return False
        return True

    async def _binding_for_loaded_keeper(
        self, session: AsyncSession, request: ManualKeeperRequest
    ) -> KeeperAccountBinding | None:
        """Verify the current proof belongs to both the loaded client and the original account."""
        selection = self._selection
        if selection is None:
            return None
        try:
            binding = await self._resolve_live_binding(session, request.wallet_public_id)
            await _require_current_live_credential(session, binding)
        except KeeperRequestStoreError:
            return None
        if (
            selection.wallet_public_id,
            selection.exchange,
            selection.mode,
            selection.environment,
            selection.credential_public_id,
            selection.credential_timestamp,
        ) != (
            request.wallet_public_id,
            ExchangeEnum.KRAKEN_FUTURES.value,
            "live",
            binding.environment,
            binding.credential_public_id,
            binding.credential_timestamp,
        ):
            return None
        if (binding.native_account_id, binding.environment) != (
            request.native_account_id,
            request.environment,
        ):
            return None
        return binding

    async def manual_close_is_current(self, request: ManualKeeperRequest) -> bool:
        """Only observe or reduce a durable round with the loaded original native account.

        Args:
            request: Active close or browser opening carrying the durable account identity.

        Returns:
            Whether the active credential and most recent proof permit the close.
        """
        async with asyncio.timeout(DATABASE_PATIENCE):
            async with self._repository.session() as session:
                current = await self._binding_for_loaded_keeper(session, request) is not None
            if current == request.close_blocked:
                async with self._repository.session() as session:
                    await record_close_binding_status(
                        session, request.public_id, blocked=not current
                    )
                    await session.commit()
        return current

    async def browser_open_is_current(
        self, request: ManualKeeperRequest, record: KeeperRecord
    ) -> bool:
        """Admit the exact claimed open only while the owner and current proof still agree.

        Args:
            request: Durable request selected for this live browser opening.
            record: Opening claim already stored in the keeper journal.

        Returns:
            Whether the owner, claim, switches and loaded account still permit the opening.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            row = await get_request_by_id(session, request.public_id)
            if row is None or (
                row.status,
                row.first_sent_client_order_id,
                row.browser_open,
            ) != ("claimed", record.order.client_order_id, True):
                return False
            binding = await self._binding_for_loaded_keeper(session, request)
            return (
                binding is not None
                and (
                    binding.credential_public_id,
                    binding.credential_timestamp,
                    binding.identity_proof_public_id,
                    binding.identity_proof_digest,
                )
                == (
                    row.credential_public_id,
                    row.credential_timestamp,
                    row.identity_proof_public_id,
                    row.identity_proof_digest,
                )
                and await _owner_still_active(session, row.requested_by_user_public_id)
                and await self._browser_trading_enabled()
            )

    async def _browser_trading_enabled(self) -> bool:
        """Reread the opening-only switches and STOP immediately before dispatch."""
        fresh = self._settings.get_setting_fresh
        return (
            is_owner_web_enabled(await fresh(FUTURES_KEEPER_OWNER_WEB_ENABLED))
            and await fresh(FUTURES_KEEPER_SWITCH) == "on"
            and await self._read_obstacle() is None
        )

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
        self, request: NewKeeperOpenRequest, *, expires_at: datetime, clock: Callable[[], datetime]
    ) -> LiveManualRequest:
        """Commit a pinned browser opening while the credential and halt state are held.

        Args:
            request: Validated live browser request and its exact verified account binding.
            expires_at: Deadline of the signed owner confirmation.
            clock: UTC clock reread inside the account, wallet and key locks.

        Returns:
            A detached snapshot of the committed or idempotently replayed request.
        """
        if request.mode != "live":
            raise KeeperRequestValidationError(REQUEST_INVALID_PAYLOAD, "A live open is required")
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)
            if (await read_fenced_live_halt(session)).latched:
                raise KeeperRequestConflictError(
                    LIVE_HALT_LATCHED, "Live trading halt is currently latched"
                )

            async def verify() -> None:
                """Check the unused confirmation after acquiring the account, wallet and key locks."""
                await self._verify_new_owner_request(session, request, expires_at, clock)

            row = await enqueue_open_request(session, request, now=clock(), verify_new=verify)
            snapshot = _snapshot(row)
            await session.commit()
        return snapshot

    async def enqueue_live_close(
        self, request: NewKeeperCloseRequest, *, expires_at: datetime, clock: Callable[[], datetime]
    ) -> LiveManualRequest:
        """Commit a browser reduce-only request for its exact owned opening.

        Args:
            request: Validated close request bound to the owner and its exact opening.
            expires_at: Deadline of the signed owner confirmation.
            clock: UTC clock reread inside the account, wallet and key locks.

        Returns:
            A detached snapshot of the committed or idempotently replayed request.
        """
        if request.mode != "live" or request.allow_operator_override:
            raise KeeperRequestValidationError(
                REQUEST_INVALID_PAYLOAD, "An owned live close is required"
            )
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)

            async def verify() -> None:
                """Check the unused confirmation after acquiring the account, wallet and key locks."""
                await self._verify_new_owner_request(session, request, expires_at, clock)

            row = await enqueue_close_request(session, request, now=clock(), verify_new=verify)
            snapshot = _snapshot(row)
            await session.commit()
        return snapshot

    async def _verify_new_owner_request(
        self,
        session: AsyncSession,
        request: NewKeeperOpenRequest | NewKeeperCloseRequest,
        expires_at: datetime,
        clock: Callable[[], datetime],
    ) -> None:
        """Check exact binding, active owner and expiry for a new browser request."""
        await self._require_confirmed_binding(session, request.binding, pin=True)
        if not await _owner_still_active(session, request.requested_by_user_public_id):
            raise KeeperRequestConflictError("owner_inactive", "The owner is no longer active")
        if clock() >= expires_at:
            raise KeeperRequestConflictError(
                "confirmation_expired", "The owner confirmation expired. Request a new one."
            )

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

    async def idempotency_key_is_unused(self, idempotency_key: str) -> bool:
        """Wait for an insert with this key that is under way, then look for its request.

        Args:
            idempotency_key: Exact key that the server issued for the submission.

        Returns:
            True when no request of anybody has the key. After the confirmation of the key is
            over, that is final.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            return await idempotency_key_is_unused(session, idempotency_key)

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
        self, wallet_public_id: str | None, *, actor_user_public_id: str
    ) -> tuple[LiveManualRequest, ...]:
        """Return the owner's active requests on the resolved live wallet and account.

        Args:
            wallet_public_id: Wallet to show, or None for all of the owner's wallets.
            actor_user_public_id: Authenticated requesting owner UUID.

        Returns:
            Detached active live requests for this owner and account, oldest first.
        """
        query = _active_live_query().where(
            *_owner_request_scope(wallet_public_id, actor_user_public_id)
        )
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            rows = await session.scalars(query)
            return tuple(_snapshot(row) for row in rows)

    async def latest_live_request_for_wallet(
        self, wallet_public_id: str | None, *, actor_user_public_id: str
    ) -> LiveManualRequest | None:
        """Return the owner's latest live request on the resolved wallet and account.

        Args:
            wallet_public_id: Wallet to show, or None for all of the owner's wallets.
            actor_user_public_id: Authenticated requesting owner UUID.

        Returns:
            The newest detached live request for this owner and account, or None.
        """
        model = FuturesKeeperRequest
        query = (
            select(model)
            .where(
                model.mode == "live", *_owner_request_scope(wallet_public_id, actor_user_public_id)
            )
            .order_by(model.created_at.desc(), model.public_id.desc())
            .limit(1)
        )
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            row = await session.scalar(query)
            return None if row is None else _snapshot(row)

    async def _resolve_live_binding(
        self, session: AsyncSession, wallet_public_id: str | None = None
    ) -> KeeperAccountBinding:
        """Resolve the latest retained proof without loading every stored observation.

        For an unscoped request, check for another wallet in the same statement so
        that the selected proof and ambiguity decision share one database snapshot.
        """
        proof = NativeAccountIdentityProof
        eligible = (
            proof.exchange == ExchangeEnum.KRAKEN_FUTURES.value,
            proof.mode == "live",
            where_current_revision(proof.known_to),
        )
        statement = select(proof.public_id, proof.wallet_public_id).where(*eligible)
        if wallet_public_id is not None:
            statement = statement.where(proof.wallet_public_id == wallet_public_id)
        latest = statement.order_by(proof.observed_at.desc(), proof.id.desc()).limit(1).subquery()
        other_wallet = (
            select(proof.id)
            .where(*eligible, proof.wallet_public_id != latest.c.wallet_public_id)
            .correlate(latest)
            .exists()
            if wallet_public_id is None
            else false()
        )
        selected = (await session.execute(select(latest.c.public_id, other_wallet))).one_or_none()
        if selected is None:
            raise KeeperRequestValidationError(
                REQUEST_INVALID_IDENTITY,
                "no verified Kraken Futures account identity proof is stored",
            )
        proof_public_id, ambiguous_wallet = selected
        if ambiguous_wallet:
            raise KeeperRequestValidationError(
                REQUEST_INVALID_IDENTITY,
                "more than one live Kraken Futures wallet has an identity proof",
            )
        try:
            bound = await get_bound_native_account_identity(session, proof_public_id)
        except NativeAccountIdentityBindingError as error:
            raise KeeperRequestValidationError(
                REQUEST_INVALID_IDENTITY,
                "stored Kraken Futures account identity proof is not valid",
            ) from error
        return KeeperAccountBinding.from_identity_proof(bound.public_id, bound.payload)

    @staticmethod
    async def _read_reference_price(
        session: AsyncSession, instrument: str, now: datetime
    ) -> tuple[Decimal, datetime] | None:
        """Read the newest stored close within the manual opening price window."""
        instrument_ids = (
            select(Instrument.public_id)
            .join(Symbol, Symbol.public_id == Instrument.symbol_public_id)
            .where(
                Symbol.native_symbol == instrument,
                Instrument.exchange.in_(
                    (ExchangeEnum.KRAKEN_FUTURES.value, ExchangeEnum.PAPER.value)
                ),
                where_current_revision(Instrument.known_to),
                where_current_revision(Symbol.known_to),
            )
        )
        statement = (
            select(Candle.close, Candle.open_at)
            .where(
                Candle.instrument_public_id.in_(instrument_ids),
                where_current_revision(Candle.known_to),
                Candle.open_at >= now - _MANUAL_REFERENCE_MAX_AGE,
                Candle.open_at <= now,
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
                stored_price = await self._read_reference_price(session, request.instrument, now)
                if stored_price is None:
                    raise KeeperRequestValidationError(
                        REQUEST_INVALID_PAYLOAD,
                        "no usable stored market price in the 48-hour window. Pass --reference-price",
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
        row = await enqueue_close_request(session, close_spec, now=now)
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
        """Atomically store a live request only when its cutoff is newer or the slot is empty.

        Args:
            request: The live request to store if its ``asked_at`` advances the setting.

        Returns:
            ``True`` when stored, ``False`` when ordering did not allow a replacement.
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
