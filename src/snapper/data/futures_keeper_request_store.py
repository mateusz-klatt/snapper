"""Durable transactional store for manual futures target keeper requests.

Every write operation serializes under a fixed global lock order:

1. ``begin_scd2_write(session)`` — enters ``READ COMMITTED`` on PostgreSQL or
   ``BEGIN IMMEDIATE`` on SQLite before the first read.
2. Stable native-account advisory lock on PostgreSQL:
   ``pg_advisory_xact_lock(hashtext('futures_keeper_account'), hashtext(slot))``
   where ``slot`` is ``environment:native_account_id:mode``. Alias wallets and
   rotated credentials targeting the same underlying Kraken Futures account take
   the exact same lock.
3. Canonical wallet advisory lock on PostgreSQL:
   ``pg_advisory_xact_lock(hashtext('futures_keeper_wallet'), hashtext(wallet))``.
4. Key advisory lock on PostgreSQL, for a new request only:
   ``pg_advisory_xact_lock(hashtext('futures_keeper_request_key'), hashtext(key))``.
   An insert holds it from its last expiry check to its commit.
   :func:`idempotency_key_is_unused` takes only this one, so it needs neither the account
   nor the wallet, and can't form a cycle with the others.

Callers own the outer transaction and commit after the store flushes. Unknown
and in-flight requests retain their slot across restarts until explicitly
resolved; only overdue ``queued`` open requests auto-expire.
"""

from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Sequence
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from typing import cast
from uuid import UUID
from uuid import uuid7

from sqlalchemy import and_
from sqlalchemy import func
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy import update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.futures_keeper_requests import ACTIVE_CLOSE_STATUSES
from snapper.core.futures_keeper_requests import ACTIVE_OPEN_STATUSES
from snapper.core.futures_keeper_requests import MAX_REFUSAL_CODE_LENGTH
from snapper.core.futures_keeper_requests import REQUEST_ACCOUNT_ACTIVE
from snapper.core.futures_keeper_requests import REQUEST_CLOSE_ALREADY_ACTIVE
from snapper.core.futures_keeper_requests import REQUEST_CLOSE_TARGET_MISMATCH
from snapper.core.futures_keeper_requests import REQUEST_CLOSE_TARGET_NOT_FOUND
from snapper.core.futures_keeper_requests import REQUEST_CLOSE_TARGET_NOT_OPEN
from snapper.core.futures_keeper_requests import REQUEST_EXPIRED
from snapper.core.futures_keeper_requests import REQUEST_IDEMPOTENCY_CONFLICT
from snapper.core.futures_keeper_requests import REQUEST_INVALID_PAYLOAD
from snapper.core.futures_keeper_requests import REQUEST_INVALID_STATE_TRANSITION
from snapper.core.futures_keeper_requests import ConclusiveNoExecutionEvidence
from snapper.core.futures_keeper_requests import KeeperAccountSlot
from snapper.core.futures_keeper_requests import KeeperRequestConflictError
from snapper.core.futures_keeper_requests import KeeperRequestEnvironment
from snapper.core.futures_keeper_requests import KeeperRequestValidationError
from snapper.core.futures_keeper_requests import KeeperRoundBinding
from snapper.core.futures_keeper_requests import NewKeeperCloseRequest
from snapper.core.futures_keeper_requests import NewKeeperOpenRequest
from snapper.core.futures_keeper_requests import canonical_decimal_text
from snapper.core.futures_keeper_requests import canonical_uuid
from snapper.core.futures_keeper_requests import require_aware_datetime
from snapper.core.futures_target_keeper import KeeperMode
from snapper.data.models import FuturesKeeperRequest
from snapper.data.order_locks import canonical_wallet
from snapper.data.repository import begin_scd2_write

_ACCOUNT_LOCK_SQL = text(
    "SELECT pg_advisory_xact_lock(hashtext('futures_keeper_account'), hashtext(:slot))"
)
_WALLET_LOCK_SQL = text(
    "SELECT pg_advisory_xact_lock(hashtext('futures_keeper_wallet'), hashtext(:wallet_id))"
)
_KEY_LOCK_SQL = text(
    "SELECT pg_advisory_xact_lock(hashtext('futures_keeper_request_key'), hashtext(:key))"
)


def _is_uuid(value: str) -> bool:
    """Return True when ``value`` parses as a valid UUID."""
    try:
        UUID(value)
    except (TypeError, ValueError):
        return False
    return True


async def _clock(session: AsyncSession, override: datetime | None = None) -> datetime:
    """Return an aware UTC instant from ``override``, PostgreSQL, or local UTC clock."""
    if override is not None:
        return require_aware_datetime(override, "now").astimezone(UTC)
    if session.get_bind().dialect.name == "postgresql":
        now: datetime = (await session.execute(select(func.clock_timestamp()))).scalar_one()
        return now.astimezone(UTC)
    return datetime.now(UTC)


async def _ensure_write_transaction(session: AsyncSession) -> None:
    """Enter READ COMMITTED on PostgreSQL or BEGIN IMMEDIATE on SQLite once per tx."""
    if not session.info.get("scd2_write_reserved"):
        await begin_scd2_write(session)


async def _lock_account(session: AsyncSession, slot: KeeperAccountSlot) -> None:
    """Acquire the stable native-account advisory lock on PostgreSQL."""
    await _ensure_write_transaction(session)
    if session.get_bind().dialect.name == "postgresql":
        await session.execute(_ACCOUNT_LOCK_SQL, {"slot": slot.lock_key})


async def _lock_wallet(session: AsyncSession, wallet_public_id: str) -> None:
    """Acquire the canonical wallet advisory lock on PostgreSQL after the account lock."""
    if session.get_bind().dialect.name == "postgresql":
        await session.execute(_WALLET_LOCK_SQL, {"wallet_id": canonical_wallet(wallet_public_id)})


async def _lock_account_and_wallet(
    session: AsyncSession, slot: KeeperAccountSlot, wallet_public_id: str
) -> None:
    """Acquire the fixed global lock order: native account slot first, wallet second."""
    await _lock_account(session, slot)
    await _lock_wallet(session, wallet_public_id)


async def _lock_key(session: AsyncSession, idempotency_key: str) -> None:
    """Acquire the advisory lock of one idempotency key on PostgreSQL as the last lock."""
    if session.get_bind().dialect.name == "postgresql":
        await session.execute(_KEY_LOCK_SQL, {"key": idempotency_key})


def _slot_of(row: FuturesKeeperRequest) -> KeeperAccountSlot:
    """Extract the immutable native-account concurrency slot of an existing row."""
    return KeeperAccountSlot(
        native_account_id=row.native_account_id,
        environment=cast(KeeperRequestEnvironment, row.environment),
        mode=cast(KeeperMode, row.mode),
    )


async def _expire_stale_queued_opens(
    session: AsyncSession, slot: KeeperAccountSlot, now: datetime
) -> int:
    """Expire overdue ``queued`` open requests without touching claimed or unknown slots."""
    result = await session.execute(
        update(FuturesKeeperRequest)
        .where(
            FuturesKeeperRequest.native_account_id == slot.native_account_id,
            FuturesKeeperRequest.environment == slot.environment,
            FuturesKeeperRequest.mode == slot.mode,
            FuturesKeeperRequest.action == "open",
            FuturesKeeperRequest.status == "queued",
            FuturesKeeperRequest.expires_at <= now,
        )
        .values(status="expired", resolved_at=now)
        .returning(FuturesKeeperRequest.public_id)
        .execution_options(synchronize_session=False)
    )
    return len(result.scalars().all())


async def _find_by_idempotency_key(
    session: AsyncSession, actor_user_public_id: str, idempotency_key: str
) -> FuturesKeeperRequest | None:
    """Load the persisted request for ``(actor, idempotency_key)`` bypassing identity cache."""
    statement = (
        select(FuturesKeeperRequest)
        .where(
            FuturesKeeperRequest.requested_by_user_public_id == actor_user_public_id,
            FuturesKeeperRequest.idempotency_key == idempotency_key,
        )
        .execution_options(populate_existing=True)
    )
    return await session.scalar(statement)


def _same_stable_scope(
    row: FuturesKeeperRequest, request: NewKeeperOpenRequest | NewKeeperCloseRequest
) -> bool:
    """Compare actor-chosen wallet, native account, environment, and mode without volatile quotes."""
    binding = request.binding
    return (
        row.wallet_public_id == binding.wallet_public_id
        and row.native_account_id == binding.native_account_id
        and row.environment == binding.environment
        and row.mode == request.mode
    )


def _matches_open_payload(row: FuturesKeeperRequest, request: NewKeeperOpenRequest) -> bool:
    """Return True when ``row`` matches the actor-chosen open terms (ignoring refreshed quote/proof)."""
    if (
        row.action != "open"
        or row.browser_open != request.browser_open
        or not _same_stable_scope(row, request)
        or row.instrument != request.instrument
        or row.side != request.side.value
        or row.size is None
        or row.expires_at is None
    ):
        return False
    return (
        Decimal(row.size) == request.size
        and (row.expires_at.astimezone(UTC) - row.created_at.astimezone(UTC)) == request.valid_for
    )


def _matches_close_payload(row: FuturesKeeperRequest, request: NewKeeperCloseRequest) -> bool:
    """Return True when ``row`` matches the actor-chosen close handle and stable account scope."""
    return (
        row.action == "close"
        and row.parent_open_public_id == request.parent_open_public_id
        and _same_stable_scope(row, request)
    )


async def find_request_by_idempotency_key(
    session: AsyncSession, actor_user_public_id: str, idempotency_key: str
) -> FuturesKeeperRequest | None:
    """Look up an existing request for ``(actor, idempotency_key)`` before regenerating quote/proof.

    Args:
        session: Caller-owned database session.
        actor_user_public_id: Requesting owner or operator UUID.
        idempotency_key: Caller idempotency key.

    Returns:
        Existing :class:`FuturesKeeperRequest` if present, else None.
    """
    if not _is_uuid(actor_user_public_id):
        return None
    cleaned = idempotency_key.strip()
    if not cleaned:
        return None
    return await _find_by_idempotency_key(session, str(UUID(actor_user_public_id)), cleaned)


async def idempotency_key_is_unused(session: AsyncSession, idempotency_key: str) -> bool:
    """Tell for good whether no request has an idempotency key, whoever asked for it.

    An insert holds the lock of its key from its last expiry check to its commit. So this
    read waits for an insert that is under way and sees its row. An insert that gets the lock
    later checks the expiry later. Once the confirmation of a key is over, True therefore
    means that no request with this key was accepted and that none can be. Nothing is written.

    Args:
        session: Caller-owned database session without an open transaction.
        idempotency_key: Exact key of the submission.

    Returns:
        True when no request of any owner, wallet or mode has the key.
    """
    await _ensure_write_transaction(session)
    await _lock_key(session, idempotency_key)
    holder = await session.scalar(
        select(FuturesKeeperRequest.public_id)
        .where(FuturesKeeperRequest.idempotency_key == idempotency_key)
        .limit(1)
    )
    return holder is None


def _resolve_open_replay(
    existing: FuturesKeeperRequest, request: NewKeeperOpenRequest
) -> FuturesKeeperRequest:
    """Return ``existing`` on exact payload match or raise an idempotency conflict."""
    if _matches_open_payload(existing, request):
        return existing
    raise KeeperRequestConflictError(
        REQUEST_IDEMPOTENCY_CONFLICT,
        "idempotency_key was already used with a different open request payload",
    )


def _resolve_close_replay(
    existing: FuturesKeeperRequest, request: NewKeeperCloseRequest
) -> FuturesKeeperRequest:
    """Return ``existing`` on exact payload match or raise an idempotency conflict."""
    if _matches_close_payload(existing, request):
        return existing
    raise KeeperRequestConflictError(
        REQUEST_IDEMPOTENCY_CONFLICT,
        "idempotency_key was already used with a different close request payload",
    )


async def enqueue_open_request(
    session: AsyncSession,
    request: NewKeeperOpenRequest,
    *,
    now: datetime | None = None,
    verify_new: Callable[[], Awaitable[None]] | None = None,
) -> FuturesKeeperRequest:
    """Atomically store one manual open request or return its idempotent replay.

    Args:
        session: Caller-owned transaction session.
        request: Validated manual open request.
        now: Optional explicit aware UTC timestamp for deterministic testing.
        verify_new: Validate an unused confirmation under the account, wallet and key locks.

    Returns:
        Newly stored ``queued`` row, or the original row on exact idempotent replay.

    Raises:
        KeeperRequestConflictError: When ``idempotency_key`` was reused with a
            different payload or an active/in-flight/unknown open already holds
            this native account slot.
    """
    slot = request.binding.account_slot(request.mode)
    await _lock_account_and_wallet(session, slot, request.binding.wallet_public_id)
    await _lock_key(session, request.idempotency_key)
    current = await _clock(session, now)
    await _expire_stale_queued_opens(session, slot, current)

    existing = await _find_by_idempotency_key(
        session, request.requested_by_user_public_id, request.idempotency_key
    )
    if existing is not None:
        return _resolve_open_replay(existing, request)
    if verify_new is not None:
        await verify_new()

    active_open = await session.scalar(
        select(FuturesKeeperRequest.public_id)
        .where(
            FuturesKeeperRequest.native_account_id == slot.native_account_id,
            FuturesKeeperRequest.environment == slot.environment,
            FuturesKeeperRequest.mode == slot.mode,
            FuturesKeeperRequest.action == "open",
            FuturesKeeperRequest.status.in_(ACTIVE_OPEN_STATUSES),
        )
        .limit(1)
    )
    if active_open is not None:
        raise KeeperRequestConflictError(
            REQUEST_ACCOUNT_ACTIVE,
            "another manual futures keeper open request or position is active on this account",
        )

    binding = request.binding
    row = FuturesKeeperRequest(
        public_id=str(uuid7()),
        parent_open_public_id=None,
        browser_open=request.browser_open,
        wallet_public_id=binding.wallet_public_id,
        native_account_id=binding.native_account_id,
        environment=binding.environment,
        credential_public_id=binding.credential_public_id,
        credential_timestamp=binding.credential_timestamp.astimezone(UTC),
        identity_proof_public_id=binding.identity_proof_public_id,
        identity_proof_digest=binding.identity_proof_digest,
        requested_by_user_public_id=request.requested_by_user_public_id,
        mode=request.mode,
        instrument=request.instrument,
        action="open",
        idempotency_key=request.idempotency_key,
        side=request.side.value,
        size=canonical_decimal_text(request.size, "size"),
        reference_price=canonical_decimal_text(request.reference_price, "reference_price"),
        reference_price_at=request.reference_price_at.astimezone(UTC),
        trading_day=None,
        round_number=None,
        first_sent_client_order_id=None,
        status="queued",
        refusal_code=None,
        created_at=current,
        expires_at=current + request.valid_for,
        claimed_at=None,
        opened_at=None,
        resolved_at=None,
    )
    try:
        async with session.begin_nested():
            session.add(row)
            await session.flush()
    except IntegrityError as exc:
        raced = await _find_by_idempotency_key(
            session, request.requested_by_user_public_id, request.idempotency_key
        )
        if raced is not None:
            return _resolve_open_replay(raced, request)
        raise KeeperRequestConflictError(REQUEST_ACCOUNT_ACTIVE) from exc
    return row


def _validate_close_parent(
    parent: FuturesKeeperRequest | None, request: NewKeeperCloseRequest
) -> FuturesKeeperRequest:
    """Verify the originating open row matches wallet, account, env, mode, actor, and state."""
    if parent is None or parent.action != "open":
        raise KeeperRequestConflictError(
            REQUEST_CLOSE_TARGET_NOT_FOUND, "originating open request does not exist"
        )
    binding = request.binding
    actor_mismatch = (
        not request.allow_operator_override
        and parent.requested_by_user_public_id != request.requested_by_user_public_id
    )
    if (
        actor_mismatch
        or parent.wallet_public_id != binding.wallet_public_id
        or parent.native_account_id != binding.native_account_id
        or parent.environment != binding.environment
        or parent.mode != request.mode
    ):
        raise KeeperRequestConflictError(
            REQUEST_CLOSE_TARGET_MISMATCH,
            "close target does not match the caller actor, wallet, native account, or mode",
        )
    if (
        parent.status != "open"
        or parent.trading_day is None
        or parent.round_number is None
        or parent.first_sent_client_order_id is None
    ):
        raise KeeperRequestConflictError(
            REQUEST_CLOSE_TARGET_NOT_OPEN,
            "originating open request is not currently in an open round ready to close",
        )
    return parent


async def enqueue_close_request(
    session: AsyncSession,
    request: NewKeeperCloseRequest,
    *,
    now: datetime | None = None,
    verify_new: Callable[[], Awaitable[None]] | None = None,
) -> FuturesKeeperRequest:
    """Atomically store one child close request bound to its originating open round.

    Args:
        session: Caller-owned transaction session.
        request: Validated close request carrying the opaque originating open UUID.
        now: Optional explicit aware UTC timestamp for deterministic testing.
        verify_new: Validate an unused confirmation under the account, wallet and key locks.

    Returns:
        Newly stored ``queued`` close child row, or the original row on exact replay.

    Raises:
        KeeperRequestConflictError: On idempotency payload mismatch, missing or
            mismatched parent open, non-open parent state, or an already active
            close child for that round.
    """
    slot = request.binding.account_slot(request.mode)
    await _lock_account_and_wallet(session, slot, request.binding.wallet_public_id)
    await _lock_key(session, request.idempotency_key)
    current = await _clock(session, now)
    await _expire_stale_queued_opens(session, slot, current)

    existing = await _find_by_idempotency_key(
        session, request.requested_by_user_public_id, request.idempotency_key
    )
    if existing is not None:
        return _resolve_close_replay(existing, request)
    if verify_new is not None:
        await verify_new()

    parent_row = await session.scalar(
        select(FuturesKeeperRequest)
        .where(FuturesKeeperRequest.public_id == request.parent_open_public_id)
        .execution_options(populate_existing=True)
    )
    parent = _validate_close_parent(parent_row, request)

    active_close = await session.scalar(
        select(FuturesKeeperRequest.public_id)
        .where(
            FuturesKeeperRequest.parent_open_public_id == parent.public_id,
            FuturesKeeperRequest.action == "close",
            FuturesKeeperRequest.status.in_(ACTIVE_CLOSE_STATUSES),
        )
        .limit(1)
    )
    if active_close is not None:
        raise KeeperRequestConflictError(
            REQUEST_CLOSE_ALREADY_ACTIVE,
            "an active close request is already outstanding for this open round",
        )

    binding = request.binding
    row = FuturesKeeperRequest(
        public_id=str(uuid7()),
        parent_open_public_id=parent.public_id,
        wallet_public_id=parent.wallet_public_id,
        native_account_id=parent.native_account_id,
        environment=parent.environment,
        credential_public_id=binding.credential_public_id,
        credential_timestamp=binding.credential_timestamp.astimezone(UTC),
        identity_proof_public_id=binding.identity_proof_public_id,
        identity_proof_digest=binding.identity_proof_digest,
        requested_by_user_public_id=request.requested_by_user_public_id,
        mode=parent.mode,
        instrument=parent.instrument,
        action="close",
        idempotency_key=request.idempotency_key,
        side=None,
        size=None,
        reference_price=None,
        reference_price_at=None,
        trading_day=parent.trading_day,
        round_number=parent.round_number,
        first_sent_client_order_id=parent.first_sent_client_order_id,
        status="queued",
        refusal_code=None,
        created_at=current,
        expires_at=None,
        claimed_at=None,
        opened_at=None,
        resolved_at=None,
    )
    try:
        async with session.begin_nested():
            session.add(row)
            await session.flush()
    except IntegrityError as exc:
        raced = await _find_by_idempotency_key(
            session, request.requested_by_user_public_id, request.idempotency_key
        )
        if raced is not None:
            return _resolve_close_replay(raced, request)
        raise KeeperRequestConflictError(REQUEST_CLOSE_ALREADY_ACTIVE) from exc
    return row


async def _load_locked_request(session: AsyncSession, public_id: str) -> FuturesKeeperRequest:
    """Lock the row's immutable account and wallet slot, then reload its latest committed state."""
    canonical_id = canonical_uuid(public_id, "public_id")
    await _ensure_write_transaction(session)
    peek = await session.scalar(
        select(FuturesKeeperRequest)
        .where(FuturesKeeperRequest.public_id == canonical_id)
        .execution_options(populate_existing=True)
    )
    if peek is None:
        raise KeeperRequestConflictError(
            REQUEST_INVALID_STATE_TRANSITION, "manual keeper request not found"
        )
    await _lock_account_and_wallet(session, _slot_of(peek), peek.wallet_public_id)
    fresh = await session.scalar(
        select(FuturesKeeperRequest)
        .where(FuturesKeeperRequest.public_id == canonical_id)
        .execution_options(populate_existing=True)
    )
    assert fresh is not None
    return fresh


def _apply_round_binding(row: FuturesKeeperRequest, round_binding: KeeperRoundBinding) -> None:
    """Bind or idempotently verify an open request's manual round tuple."""
    if row.first_sent_client_order_id is not None:
        same = (
            row.trading_day == round_binding.trading_day
            and row.round_number == round_binding.round_number
            and row.first_sent_client_order_id == round_binding.first_sent_client_order_id
        )
        if not same:
            raise KeeperRequestConflictError(
                REQUEST_INVALID_STATE_TRANSITION,
                "open request is already bound to a different manual round",
            )
        return
    row.trading_day = round_binding.trading_day
    row.round_number = round_binding.round_number
    row.first_sent_client_order_id = round_binding.first_sent_client_order_id


async def claim_next_request(
    session: AsyncSession,
    slot: KeeperAccountSlot,
    *,
    now: datetime | None = None,
) -> FuturesKeeperRequest | None:
    """Claim the next waiting ``queued`` request for ``slot`` after expiring stale opens.

    Args:
        session: Caller-owned transaction session.
        slot: Stable native account, environment, and mode slot.
        now: Optional explicit aware UTC timestamp.

    Returns:
        The newly ``claimed`` row, or None when no waiting request exists.
    """
    await _lock_account(session, slot)
    current = await _clock(session, now)
    await _expire_stale_queued_opens(session, slot, current)

    queued = await session.scalar(
        select(FuturesKeeperRequest)
        .where(
            FuturesKeeperRequest.native_account_id == slot.native_account_id,
            FuturesKeeperRequest.environment == slot.environment,
            FuturesKeeperRequest.mode == slot.mode,
            FuturesKeeperRequest.status == "queued",
        )
        .order_by(FuturesKeeperRequest.created_at.asc(), FuturesKeeperRequest.public_id.asc())
        .limit(1)
        .execution_options(populate_existing=True)
    )
    if queued is None:
        return None
    await _lock_wallet(session, queued.wallet_public_id)
    queued.status = "claimed"
    queued.claimed_at = current
    await session.flush()
    return queued


async def bind_open_round(
    session: AsyncSession,
    public_id: str,
    round_binding: KeeperRoundBinding,
    *,
    now: datetime | None = None,
    clock: Callable[[], datetime] | None = None,
) -> FuturesKeeperRequest:
    """Attach the exact manual round and first ``SENT`` client ID onto a claimed open request.

    Rechecks the request's ``expires_at`` deadline under the account and wallet locks
    before committing a fresh ``SENT`` binding, so a restart or lock wait past the
    opening window cannot emit a stale opening order.

    Args:
        session: Caller-owned transaction session.
        public_id: UUID of the claimed ``open`` request.
        round_binding: Exact trading day, positive round number, and first ``SENT`` UUID.
        now: Optional explicit aware UTC timestamp for expiry recheck.
        clock: Optional fresh send-admission clock read after taking the locks. When provided,
            it takes precedence over ``now`` and checks expiry even for an existing binding.

    Returns:
        Updated ``FuturesKeeperRequest`` row.

    Raises:
        KeeperRequestConflictError: When not an ``open`` request in ``claimed`` or
            ``venue_unknown`` state, when already bound to another round, or when expiry has
            passed before first binding or the requested fresh admission check.
    """
    row = await _load_locked_request(session, public_id)
    if row.action != "open" or row.status not in ("claimed", "venue_unknown"):
        raise KeeperRequestConflictError(
            REQUEST_INVALID_STATE_TRANSITION,
            "round binding requires an open request in claimed or venue_unknown status",
        )
    if row.expires_at is not None and (clock is not None or row.first_sent_client_order_id is None):
        current = await _clock(session, clock() if clock is not None else now)
        if current >= row.expires_at.astimezone(UTC):
            raise KeeperRequestConflictError(
                REQUEST_EXPIRED,
                "manual open request expired before its opening SENT record could be bound",
            )
    _apply_round_binding(row, round_binding)
    await session.flush()
    return row


async def mark_request_open(
    session: AsyncSession,
    public_id: str,
    *,
    round_binding: KeeperRoundBinding | None = None,
    now: datetime | None = None,
) -> FuturesKeeperRequest:
    """Transition a claimed or unknown ``open`` request to ``open`` and stamp ``opened_at``.

    Once ``opened_at`` is stamped, the request represents an opened position and
    can terminate only as ``closed``.

    Args:
        session: Caller-owned transaction session.
        public_id: UUID of the ``open`` request.
        round_binding: Optional round binding if not attached yet.
        now: Optional explicit aware UTC timestamp for ``opened_at``.

    Returns:
        Updated ``open`` row.
    """
    row = await _load_locked_request(session, public_id)
    if row.action != "open" or row.status not in ("claimed", "venue_unknown"):
        raise KeeperRequestConflictError(
            REQUEST_INVALID_STATE_TRANSITION,
            "only claimed or venue_unknown open requests may transition to open",
        )
    if round_binding is not None:
        _apply_round_binding(row, round_binding)
    if row.first_sent_client_order_id is None:
        raise KeeperRequestConflictError(
            REQUEST_INVALID_STATE_TRANSITION,
            "open request requires a bound round and first_sent_client_order_id before opening",
        )
    row.status = "open"
    if row.opened_at is None:
        row.opened_at = await _clock(session, now)
    await session.flush()
    return row


async def _require_closable_parent(
    session: AsyncSession, parent_open_public_id: str | None
) -> FuturesKeeperRequest:
    """Load the originating open parent for a close child, failing closed if non-active."""
    parent = await session.scalar(
        select(FuturesKeeperRequest)
        .where(FuturesKeeperRequest.public_id == parent_open_public_id)
        .execution_options(populate_existing=True)
    )
    if parent is None or parent.status not in ("open", "closing", "venue_unknown"):
        raise KeeperRequestConflictError(
            REQUEST_INVALID_STATE_TRANSITION,
            "originating open request is not closable from its current state",
        )
    return parent


async def mark_request_closing(session: AsyncSession, public_id: str) -> FuturesKeeperRequest:
    """Transition an active close child (and its parent open) or an open parent to ``closing``.

    Child-initiated closing and keeper auto-closing are mutually exclusive on the
    originating open row, so a later refusal of a waiting close child can never
    revert an independent keeper auto-close back to ``open``.

    Args:
        session: Caller-owned transaction session.
        public_id: UUID of the ``close`` child or ``open`` parent request.

    Returns:
        Updated row in ``closing`` status.
    """
    row = await _load_locked_request(session, public_id)
    if row.action == "close":
        if row.status not in ("claimed", "venue_unknown"):
            raise KeeperRequestConflictError(
                REQUEST_INVALID_STATE_TRANSITION,
                "close request must be claimed or venue_unknown before closing",
            )
        parent = await _require_closable_parent(session, row.parent_open_public_id)
        if parent.status != "open":
            raise KeeperRequestConflictError(
                REQUEST_INVALID_STATE_TRANSITION,
                "originating open request is already closing or not in open state",
            )
        parent.status = "closing"
        row.status = "closing"
    else:
        if (
            row.status not in ("open", "venue_unknown")
            or row.opened_at is None
            or row.first_sent_client_order_id is None
        ):
            raise KeeperRequestConflictError(
                REQUEST_INVALID_STATE_TRANSITION,
                "open request must have an opened bound round before closing",
            )
        active_child_closing = await session.scalar(
            select(FuturesKeeperRequest.public_id)
            .where(
                FuturesKeeperRequest.parent_open_public_id == row.public_id,
                FuturesKeeperRequest.action == "close",
                FuturesKeeperRequest.status.in_(("closing", "venue_unknown")),
            )
            .limit(1)
        )
        if active_child_closing is not None:
            raise KeeperRequestConflictError(
                REQUEST_INVALID_STATE_TRANSITION,
                "child close request is already closing or venue_unknown for this round",
            )
        row.status = "closing"
    await session.flush()
    return row


async def mark_request_venue_unknown(
    session: AsyncSession,
    public_id: str,
    *,
    round_binding: KeeperRoundBinding | None = None,
) -> FuturesKeeperRequest:
    """Transition an in-flight request to ``venue_unknown``, retaining its slot across restarts.

    Args:
        session: Caller-owned transaction session.
        public_id: UUID of the in-flight request (bound ``claimed`` or ``closing``
            open, or ``closing`` close child).
        round_binding: Optional round binding for an ``open`` whose ``SENT`` committed.

    Returns:
        Updated row in ``venue_unknown`` status.
    """
    row = await _load_locked_request(session, public_id)
    if row.action == "close":
        if row.status != "closing" or round_binding is not None:
            raise KeeperRequestConflictError(
                REQUEST_INVALID_STATE_TRANSITION,
                "close requests may only enter venue_unknown from closing without round binding",
            )
    else:
        if row.status not in ("claimed", "closing"):
            raise KeeperRequestConflictError(
                REQUEST_INVALID_STATE_TRANSITION,
                "only claimed or closing open requests may enter venue_unknown",
            )
        if round_binding is not None:
            _apply_round_binding(row, round_binding)
        if row.first_sent_client_order_id is None:
            raise KeeperRequestConflictError(
                REQUEST_INVALID_STATE_TRANSITION,
                "open request requires a bound SENT order before entering venue_unknown",
            )
    row.status = "venue_unknown"
    await session.flush()
    return row


async def mark_request_closed(
    session: AsyncSession,
    public_id: str,
    *,
    now: datetime | None = None,
) -> FuturesKeeperRequest:
    """Mark a close child (and its parent open) or an open parent terminally ``closed``.

    Args:
        session: Caller-owned transaction session.
        public_id: UUID of the ``close`` child or ``open`` parent request.
        now: Optional explicit aware UTC resolution timestamp.

    Returns:
        Updated row in ``closed`` status.
    """
    row = await _load_locked_request(session, public_id)
    current = await _clock(session, now)
    if row.action == "close":
        if row.status not in ("claimed", "closing", "venue_unknown"):
            raise KeeperRequestConflictError(
                REQUEST_INVALID_STATE_TRANSITION,
                "close request must be claimed, closing, or venue_unknown to close",
            )
        parent = await _require_closable_parent(session, row.parent_open_public_id)
        row.status = "closed"
        row.resolved_at = current
        parent.status = "closed"
        parent.resolved_at = current
    else:
        if (
            row.status not in ("open", "closing", "venue_unknown")
            or row.opened_at is None
            or row.first_sent_client_order_id is None
        ):
            raise KeeperRequestConflictError(
                REQUEST_INVALID_STATE_TRANSITION,
                "open request must be opened with a bound round before closing",
            )
        row.status = "closed"
        row.resolved_at = current
        await session.execute(
            update(FuturesKeeperRequest)
            .where(
                FuturesKeeperRequest.parent_open_public_id == row.public_id,
                FuturesKeeperRequest.action == "close",
                FuturesKeeperRequest.status.in_(ACTIVE_CLOSE_STATUSES),
            )
            .values(
                status="closed",
                claimed_at=func.coalesce(FuturesKeeperRequest.claimed_at, current),
                resolved_at=current,
            )
            .execution_options(synchronize_session=False)
        )
    await session.flush()
    return row


async def record_close_binding_status(
    session: AsyncSession, request_id: str, *, blocked: bool
) -> None:
    """Expose a recoverable account refusal without changing the open round or close request."""
    row = await _load_locked_request(session, request_id)
    active = ACTIVE_OPEN_STATUSES if row.action == "open" else ACTIVE_CLOSE_STATUSES
    if row.status in active:
        row.close_blocked = blocked
        await session.flush()


async def mark_request_refused(
    session: AsyncSession,
    public_id: str,
    refusal_code: str,
    *,
    now: datetime | None = None,
) -> FuturesKeeperRequest:
    """Terminally refuse a pre-send request (including ``strategy_conflict``).

    Refuses only requests that have not yet committed a venue send: ``queued`` or
    unbound ``claimed`` opens (``first_sent_client_order_id IS NULL``), and
    ``queued`` or pre-send ``claimed`` closes. Bound ``SENT`` or ``venue_unknown``
    requests must settle via :func:`settle_sent_request_no_execution`.

    Args:
        session: Caller-owned transaction session.
        public_id: UUID of the pre-send request to refuse.
        refusal_code: Non-blank machine-readable refusal reason (<= 64 chars).
        now: Optional explicit aware UTC resolution timestamp.

    Returns:
        Updated row in ``refused`` status.
    """
    cleaned = refusal_code.strip()
    if not cleaned or len(cleaned) > MAX_REFUSAL_CODE_LENGTH:
        raise KeeperRequestValidationError(
            REQUEST_INVALID_PAYLOAD,
            f"refusal_code must be 1..{MAX_REFUSAL_CODE_LENGTH} non-blank characters",
        )
    row = await _load_locked_request(session, public_id)
    if row.status not in ("queued", "claimed"):
        raise KeeperRequestConflictError(
            REQUEST_INVALID_STATE_TRANSITION,
            "only pre-send queued or claimed requests may be refused directly",
        )
    if row.action == "open" and row.first_sent_client_order_id is not None:
        raise KeeperRequestConflictError(
            REQUEST_INVALID_STATE_TRANSITION,
            "open request with bound SENT order requires conclusive no-execution settlement",
        )
    row.status = "refused"
    row.refusal_code = cleaned
    row.resolved_at = await _clock(session, now)
    await session.flush()
    return row


async def mark_request_expired(
    session: AsyncSession,
    public_id: str,
    *,
    now: datetime | None = None,
) -> FuturesKeeperRequest:
    """Terminally expire an overdue unbound ``open`` request whose deadline has passed.

    Never expires a request before ``expires_at`` and never expires an open that
    already bound a ``SENT`` order or entered ``venue_unknown``.

    Args:
        session: Caller-owned transaction session.
        public_id: UUID of the unbound ``open`` request.
        now: Optional explicit aware UTC resolution timestamp.

    Returns:
        Updated row in ``expired`` status.
    """
    row = await _load_locked_request(session, public_id)
    if (
        row.action != "open"
        or row.status not in ("queued", "claimed")
        or row.first_sent_client_order_id is not None
        or row.expires_at is None
    ):
        raise KeeperRequestConflictError(
            REQUEST_INVALID_STATE_TRANSITION,
            "only unbound queued or claimed open requests may expire by deadline",
        )
    current = await _clock(session, now)
    if current < row.expires_at.astimezone(UTC):
        raise KeeperRequestConflictError(
            REQUEST_INVALID_STATE_TRANSITION,
            "open request has not reached its expires_at deadline yet",
        )
    row.status = "expired"
    row.resolved_at = current
    await session.flush()
    return row


async def settle_sent_request_no_execution(
    session: AsyncSession,
    public_id: str,
    evidence: ConclusiveNoExecutionEvidence,
    *,
    now: datetime | None = None,
) -> FuturesKeeperRequest:
    """Settle a bound ``SENT`` or ``venue_unknown`` open using conclusive negative evidence.

    Accepts only fenced proof for an un-opened ``open`` request matching its bound
    ``first_sent_client_order_id`` and observed at or after claim time. Close
    requests carry their parent's opening ID for round identity only and cannot be
    settled through this function.

    Args:
        session: Caller-owned transaction session.
        public_id: UUID of the bound ``claimed`` or ``venue_unknown`` open request.
        evidence: Verified :class:`ConclusiveNoExecutionEvidence` matching the bound open order.
        now: Optional explicit aware UTC resolution timestamp.

    Returns:
        Terminally ``expired`` or ``refused`` open request row.
    """
    row = await _load_locked_request(session, public_id)
    if (
        row.action != "open"
        or row.status not in ("claimed", "venue_unknown")
        or row.opened_at is not None
    ):
        raise KeeperRequestConflictError(
            REQUEST_INVALID_STATE_TRANSITION,
            "only un-opened claimed or venue_unknown opens accept no-execution settlement",
        )
    if (
        row.first_sent_client_order_id is None
        or row.first_sent_client_order_id != evidence.client_order_id
    ):
        raise KeeperRequestConflictError(
            REQUEST_INVALID_STATE_TRANSITION,
            "conclusive no-execution evidence must match the request's bound SENT client order ID",
        )
    current = await _clock(session, now)
    claimed_floor = (row.claimed_at or row.created_at).astimezone(UTC)
    observed = evidence.observed_at.astimezone(UTC)
    if observed < claimed_floor or observed > current:
        raise KeeperRequestConflictError(
            REQUEST_INVALID_STATE_TRANSITION,
            "conclusive no-execution evidence must lie within [claimed_at, now]",
        )
    if evidence.kind == "venue_expired":
        row.status = "expired"
        row.refusal_code = None
    else:
        row.status = "refused"
        row.refusal_code = evidence.reason
    row.resolved_at = current
    await session.flush()
    return row


async def get_request_by_id(
    session: AsyncSession,
    public_id: str,
    *,
    actor_user_public_id: str | None = None,
) -> FuturesKeeperRequest | None:
    """Fetch one durable manual keeper request by UUID, failing closed on malformed IDs.

    Args:
        session: Caller-owned database session.
        public_id: Request UUID string.
        actor_user_public_id: Optional owner actor filter.

    Returns:
        Matching :class:`FuturesKeeperRequest`, or None if absent or malformed.
    """
    if not _is_uuid(public_id):
        return None
    statement = select(FuturesKeeperRequest).where(
        FuturesKeeperRequest.public_id == str(UUID(public_id))
    )
    if actor_user_public_id is not None:
        if not _is_uuid(actor_user_public_id):
            return None
        statement = statement.where(
            FuturesKeeperRequest.requested_by_user_public_id == str(UUID(actor_user_public_id))
        )
    return await session.scalar(statement.execution_options(populate_existing=True))


async def list_active_requests(
    session: AsyncSession,
    slot: KeeperAccountSlot,
) -> Sequence[FuturesKeeperRequest]:
    """Return active open and active close requests currently occupying ``slot``.

    Args:
        session: Caller-owned database session.
        slot: Stable native account, environment, and mode slot.

    Returns:
        Active rows ordered oldest first.
    """
    statement = (
        select(FuturesKeeperRequest)
        .where(
            FuturesKeeperRequest.native_account_id == slot.native_account_id,
            FuturesKeeperRequest.environment == slot.environment,
            FuturesKeeperRequest.mode == slot.mode,
            or_(
                and_(
                    FuturesKeeperRequest.action == "open",
                    FuturesKeeperRequest.status.in_(ACTIVE_OPEN_STATUSES),
                ),
                and_(
                    FuturesKeeperRequest.action == "close",
                    FuturesKeeperRequest.status.in_(ACTIVE_CLOSE_STATUSES),
                ),
            ),
        )
        .order_by(FuturesKeeperRequest.created_at.asc(), FuturesKeeperRequest.public_id.asc())
        .execution_options(populate_existing=True)
    )
    return (await session.scalars(statement)).all()
