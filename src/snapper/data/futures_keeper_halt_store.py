"""Live-halt visibility, pre-send refusal, and verified account binding for the futures keeper.

This module bridges the durable manual keeper request store and the append-only
``futures_keeper_records`` journal with the live halt latch, sweep, reset check,
and owner paging scanner without adding cyclic locks:

- Callers running under ``reserve_live_halt_write`` take ``snapper.live_halt``
  first; pre-send refusals inside this module then take ``futures_keeper_account``
  and ``futures_keeper_wallet`` in sorted slot order.
- Unsettled post-``SENT`` manual opens and unsettled live strategy ``SENT``
  openings are never auto-expired by elapsed time; they remain visible to the
  stop sweep, status read, reset blocker, and owner paging until authoritative
  venue evidence arrives.
"""

from dataclasses import dataclass
from datetime import UTC
from datetime import date
from datetime import datetime
from typing import Final

from sqlalchemy import and_
from sqlalchemy import exists
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased
from sqlalchemy.sql.elements import ColumnElement

from snapper.core.futures_keeper_requests import REQUEST_INVALID_IDENTITY
from snapper.core.futures_keeper_requests import KeeperAccountBinding
from snapper.core.futures_keeper_requests import KeeperRequestConflictError
from snapper.core.futures_keeper_requests import KeeperRequestEnvironment
from snapper.core.futures_keeper_requests import KeeperRequestValidationError
from snapper.core.futures_keeper_requests import canonical_uuid
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import FILL_PREFIX
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import REFUSED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import SETTLE_TIME
from snapper.core.types import ExchangeEnum
from snapper.data.futures_keeper_request_store import mark_request_refused
from snapper.data.models import FuturesKeeperRecord
from snapper.data.models import FuturesKeeperRequest
from snapper.data.models import NativeAccountIdentityProof
from snapper.data.models import WalletCredential
from snapper.data.models import where_current_revision
from snapper.data.native_account_identity_store import NativeAccountIdentityBindingError
from snapper.data.native_account_identity_store import get_bound_native_account_identity

LIVE_HALT_KEEPER_REFUSAL_CODE: Final[str] = "live_halt_latched"
_SETTLING_EVENTS: Final[tuple[str, ...]] = (ACCEPTED, EXPIRED, REFUSED, FINISHED)


@dataclass(frozen=True, slots=True)
class UnsettledKeeperOpening:
    """One live futures keeper opening whose venue outcome is not yet authoritative.

    Covers both post-``SENT`` durable manual opens and unsettled live strategy
    opening ``SENT`` records in ``futures_keeper_records``.

    Attributes:
        client_order_id: Exact deterministic Kraken client order ID of the opening.
        wallet_public_id: Local wallet UUID owning the keeper account.
        instrument: Canonical keeper perpetual contract.
        trading_day: Trading day of the opening round.
        round_number: Positive manual round number, or ``0`` for a strategy round.
        sent_at: Aware timestamp when the opening ``SENT`` or claim was recorded.
        request_public_id: Durable manual request UUID, or None for a strategy round.
        request_status: Current manual request status (``claimed`` or ``venue_unknown``),
            or None for a strategy round.
        environment: Bound environment when known from the manual request.
        native_account_id: Bound native Kraken Futures account UID when known.
        credential_public_id: Bound credential UUID when known.
        has_sent_record: Whether the ``SENT`` row exists in ``futures_keeper_records``.
    """

    client_order_id: str
    wallet_public_id: str
    instrument: str
    trading_day: date
    round_number: int
    sent_at: datetime
    request_public_id: str | None = None
    request_status: str | None = None
    environment: str | None = None
    native_account_id: str | None = None
    credential_public_id: str | None = None
    has_sent_record: bool = True


def _pre_send_live_open_filter() -> ColumnElement[bool]:
    """Match live manual opens that have not yet committed a ``SENT`` order."""
    return and_(
        FuturesKeeperRequest.mode == "live",
        FuturesKeeperRequest.action == "open",
        or_(
            FuturesKeeperRequest.status == "queued",
            and_(
                FuturesKeeperRequest.status == "claimed",
                FuturesKeeperRequest.first_sent_client_order_id.is_(None),
            ),
        ),
    )


async def has_live_pre_send_manual_opens(session: AsyncSession) -> bool:
    """Return True when any pre-``SENT`` live manual open awaits refusal under halt.

    Args:
        session: Caller-owned database session.

    Returns:
        Whether at least one live ``queued`` or unbound ``claimed`` open exists.
    """
    found = await session.scalar(
        select(FuturesKeeperRequest.public_id).where(_pre_send_live_open_filter()).limit(1)
    )
    return found is not None


async def refuse_live_pre_send_manual_opens(
    session: AsyncSession,
    *,
    now: datetime | None = None,
) -> list[FuturesKeeperRequest]:
    """Terminally refuse every pre-``SENT`` live manual open under an active live halt.

    Callers hold ``reserve_live_halt_write(session)``. Rows are processed in
    deterministic ``(environment, native_account_id, wallet_public_id, public_id)``
    order so advisory locks never form a cycle.

    Args:
        session: Caller-owned live-halt sweep transaction.
        now: Optional explicit aware UTC refusal timestamp.

    Returns:
        Manual open rows transitioned to ``refused`` with ``live_halt_latched``.
    """
    candidates = (
        await session.scalars(
            select(FuturesKeeperRequest.public_id)
            .where(_pre_send_live_open_filter())
            .order_by(
                FuturesKeeperRequest.environment.asc(),
                FuturesKeeperRequest.native_account_id.asc(),
                FuturesKeeperRequest.wallet_public_id.asc(),
                FuturesKeeperRequest.public_id.asc(),
            )
        )
    ).all()
    refused: list[FuturesKeeperRequest] = []
    for public_id in candidates:
        try:
            row = await mark_request_refused(
                session, public_id, LIVE_HALT_KEEPER_REFUSAL_CODE, now=now
            )
        except KeeperRequestConflictError:
            continue
        refused.append(row)
    return refused


async def unsettled_live_keeper_openings(
    session: AsyncSession,
) -> list[UnsettledKeeperOpening]:
    """Discover every unsettled live keeper opening (manual and strategy) without auto-expiry.

    Args:
        session: Caller-owned database session.

    Returns:
        Unified, deduplicated list of unsettled live openings sorted oldest first.
    """
    sibling = aliased(FuturesKeeperRecord)
    settled_exists = exists(
        select(sibling.client_order_id).where(
            sibling.client_order_id == FuturesKeeperRecord.client_order_id,
            or_(
                sibling.event.in_(_SETTLING_EVENTS),
                sibling.event.like(f"{FILL_PREFIX}%"),
            ),
        )
    )
    sent_rows = (
        await session.scalars(
            select(FuturesKeeperRecord).where(
                FuturesKeeperRecord.mode == "live",
                FuturesKeeperRecord.purpose == "open",
                FuturesKeeperRecord.event == SENT,
                ~settled_exists,
            )
        )
    ).all()
    manual_rows = (
        await session.scalars(
            select(FuturesKeeperRequest).where(
                FuturesKeeperRequest.mode == "live",
                FuturesKeeperRequest.action == "open",
                FuturesKeeperRequest.status.in_(("claimed", "venue_unknown")),
                FuturesKeeperRequest.first_sent_client_order_id.is_not(None),
                FuturesKeeperRequest.trading_day.is_not(None),
                FuturesKeeperRequest.round_number.is_not(None),
            )
        )
    ).all()

    by_cid: dict[str, UnsettledKeeperOpening] = {}
    for rec in sent_rows:
        by_cid[rec.client_order_id] = UnsettledKeeperOpening(
            client_order_id=rec.client_order_id,
            wallet_public_id=rec.wallet_public_id,
            instrument=rec.instrument,
            trading_day=rec.trading_day,
            round_number=rec.round_number,
            sent_at=rec.happened_at.astimezone(UTC),
            has_sent_record=True,
        )
    for req in manual_rows:
        cid = req.first_sent_client_order_id
        assert cid is not None and req.trading_day is not None and req.round_number is not None
        existing = by_cid.get(cid)
        by_cid[cid] = UnsettledKeeperOpening(
            client_order_id=cid,
            wallet_public_id=req.wallet_public_id,
            instrument=req.instrument,
            trading_day=req.trading_day,
            round_number=req.round_number,
            sent_at=(
                existing.sent_at
                if existing is not None
                else (req.claimed_at or req.created_at).astimezone(UTC)
            ),
            request_public_id=req.public_id,
            request_status=req.status,
            environment=req.environment,
            native_account_id=req.native_account_id,
            credential_public_id=req.credential_public_id,
            has_sent_record=existing is not None,
        )
    return sorted(by_cid.values(), key=lambda item: (item.sent_at, item.client_order_id))


async def unknown_live_keeper_openings_to_page(
    session: AsyncSession,
    *,
    now: datetime,
    halt_latched: bool,
) -> list[UnsettledKeeperOpening]:
    """Select unsettled live keeper openings that require a safety-critical owner page.

    Pages immediately for any explicit ``venue_unknown`` manual open, immediately for
    any unsettled live keeper opening while a live halt is latched, and after
    ``SETTLE_TIME`` for any unanswered live opening outside a halt.

    Args:
        session: Caller-owned database session.
        now: Reference aware UTC timestamp.
        halt_latched: Whether a live halt episode is currently active.

    Returns:
        Unsettled openings eligible for deduplicated owner paging.
    """
    reference = now.astimezone(UTC)
    openings = await unsettled_live_keeper_openings(session)
    return [
        item
        for item in openings
        if item.request_status == "venue_unknown"
        or halt_latched
        or reference - item.sent_at >= SETTLE_TIME
    ]


async def resolve_live_keeper_account_binding(
    session: AsyncSession,
    *,
    wallet_public_id: str | None = None,
    environment: KeeperRequestEnvironment | None = None,
) -> KeeperAccountBinding:
    """Resolve and independently verify the active Kraken Futures live account binding.

    Requires an active ``kraken_futures`` credential matching the newest verified
    ``NativeAccountIdentityProof`` for that wallet and environment. Fails closed when
    no verified proof exists, when the credential rotated without a fresh proof, or
    when multiple wallets exist without an explicit ``wallet_public_id``.

    Args:
        session: Caller-owned database session.
        wallet_public_id: Optional local wallet UUID; when omitted, requires exactly
            one active Kraken Futures wallet.
        environment: Optional explicit ``production`` or ``demo`` filter.

    Returns:
        Verified :class:`KeeperAccountBinding`.

    Raises:
        KeeperRequestValidationError: When the wallet, credential, or native account
            identity proof is absent, ambiguous, rotated, or conflicting.
    """
    cred_filters = [
        WalletCredential.exchange == ExchangeEnum.KRAKEN_FUTURES.value,
        where_current_revision(WalletCredential.known_to),
    ]
    if wallet_public_id is not None:
        cred_filters.append(
            WalletCredential.wallet_public_id
            == canonical_uuid(wallet_public_id, "wallet_public_id")
        )
    credentials = (await session.scalars(select(WalletCredential).where(*cred_filters))).all()
    if len(credentials) != 1:
        detail = (
            "no active Kraken Futures credential found for the target wallet"
            if not credentials
            else "multiple active Kraken Futures wallets exist; pass --wallet explicitly"
        )
        raise KeeperRequestValidationError(REQUEST_INVALID_IDENTITY, detail)
    credential = credentials[0]

    proof_filters = [
        NativeAccountIdentityProof.wallet_public_id == credential.wallet_public_id,
        NativeAccountIdentityProof.exchange == ExchangeEnum.KRAKEN_FUTURES.value,
        NativeAccountIdentityProof.mode == "live",
    ]
    if environment is not None:
        proof_filters.append(NativeAccountIdentityProof.environment == environment)
    proof_row = await session.scalar(
        select(NativeAccountIdentityProof)
        .where(*proof_filters)
        .order_by(
            NativeAccountIdentityProof.family_sequence.desc(),
            NativeAccountIdentityProof.id.desc(),
        )
        .limit(1)
    )
    if proof_row is None:
        raise KeeperRequestValidationError(
            REQUEST_INVALID_IDENTITY,
            "no verified Kraken Futures native account identity proof exists for this wallet",
        )
    try:
        bound = await get_bound_native_account_identity(session, proof_row.public_id)
    except NativeAccountIdentityBindingError as exc:
        raise KeeperRequestValidationError(
            REQUEST_INVALID_IDENTITY,
            "stored Kraken Futures native account identity proof failed verification",
        ) from exc
    binding = KeeperAccountBinding.from_identity_proof(bound.public_id, bound.payload)
    if (
        binding.credential_public_id != credential.public_id
        or binding.credential_timestamp != credential.timestamp.astimezone(UTC)
    ):
        raise KeeperRequestValidationError(
            REQUEST_INVALID_IDENTITY,
            "Kraken Futures credential rotated since the latest verified native identity proof",
        )
    return binding
