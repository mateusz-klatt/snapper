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
  venue evidence arrives. :func:`~snapper.core.futures_target_keeper.judge_order`
  decides that, as it does for the requests themselves.
- Once the records hold the end of its round, such an opening can't change anything any
  more, because ``finished`` is written only after the account has stayed flat past the
  order's last possible moment. So it doesn't hold up the reset. Its result is still
  unknown, and the owners are still told.
"""

from dataclasses import dataclass
from datetime import UTC
from datetime import date
from datetime import datetime
from typing import Final

from sqlalchemy import and_
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from snapper.core.futures_keeper_requests import OPENING_UNKNOWN_REASON
from snapper.core.futures_keeper_requests import REQUEST_INVALID_IDENTITY
from snapper.core.futures_keeper_requests import KeeperAccountBinding
from snapper.core.futures_keeper_requests import KeeperCredential
from snapper.core.futures_keeper_requests import KeeperRequestConflictError
from snapper.core.futures_keeper_requests import KeeperRequestEnvironment
from snapper.core.futures_keeper_requests import KeeperRequestValidationError
from snapper.core.futures_keeper_requests import canonical_uuid
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import NEWS_TIME
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import SETTLE_TIME
from snapper.core.futures_target_keeper import judge_order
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
        request_status: Current manual request status, or None for a strategy round.
        environment: Bound environment when known from the manual request.
        native_account_id: Bound native Kraken Futures account UID when known.
        credential_public_id: Bound credential UUID when known.
        has_sent_record: Whether the ``SENT`` row exists in ``futures_keeper_records``.
        ended_at: When the records say that nothing is left of its round, or None. After that
            the order can't change anything, but nobody knows whether it was executed.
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
    ended_at: datetime | None = None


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


def _round_of(row: FuturesKeeperRecord) -> tuple[str, str, date, int]:
    """Name the round of a live record. A second opening order has another ID, but this too."""
    return row.wallet_public_id, row.instrument, row.trading_day, row.round_number


async def _unknown_sends(
    session: AsyncSession,
) -> tuple[dict[str, UnsettledKeeperOpening], frozenset[str]]:
    """Judge every live opening order that ever left, from its own records.

    Returns:
        The orders whose fate is unknown, by their ID, and the IDs of all that are settled.
    """
    rows = (
        await session.scalars(
            select(FuturesKeeperRecord).where(
                FuturesKeeperRecord.mode == "live", FuturesKeeperRecord.purpose == "open"
            )
        )
    ).all()
    events: dict[str, set[str]] = {}
    for row in rows:
        events.setdefault(row.client_order_id, set()).add(row.event)
    unknown = {cid for cid, found in events.items() if judge_order(found) == "unknown"}
    ends = {
        _round_of(row): row.happened_at.astimezone(UTC) for row in rows if row.event == FINISHED
    }
    sends = {
        row.client_order_id: UnsettledKeeperOpening(
            client_order_id=row.client_order_id,
            wallet_public_id=row.wallet_public_id,
            instrument=row.instrument,
            trading_day=row.trading_day,
            round_number=row.round_number,
            sent_at=row.happened_at.astimezone(UTC),
            ended_at=ends.get(_round_of(row)),
        )
        for row in rows
        if row.event == SENT and row.client_order_id in unknown
    }
    return sends, frozenset(events) - unknown


def _with_request(
    req: FuturesKeeperRequest, sent: UnsettledKeeperOpening | None
) -> UnsettledKeeperOpening:
    """Add what the request of an operator knows about its opening order."""
    cid, day, number = req.first_sent_client_order_id, req.trading_day, req.round_number
    assert cid is not None and day is not None and number is not None
    asked_at = (req.claimed_at or req.created_at).astimezone(UTC)
    return UnsettledKeeperOpening(
        client_order_id=cid,
        wallet_public_id=req.wallet_public_id,
        instrument=req.instrument,
        trading_day=day,
        round_number=number,
        sent_at=asked_at if sent is None else sent.sent_at,
        request_public_id=req.public_id,
        request_status=req.status,
        environment=req.environment,
        native_account_id=req.native_account_id,
        credential_public_id=req.credential_public_id,
        has_sent_record=sent is not None,
        ended_at=None if sent is None else sent.ended_at,
    )


def _knows_fate(req: FuturesKeeperRequest) -> bool:
    """Report whether a request itself says what became of its opening order.

    It does once it was open, and once it has ended on proof that nothing was executed. The
    record of Kraken's answer may have got lost since then. A closing order may be
    unanswered, but that is another order.
    """
    is_settled = req.status in ("expired", "refused")
    is_proven = is_settled and req.refusal_code != OPENING_UNKNOWN_REASON
    return req.opened_at is not None or is_proven


async def _unknown_live_openings(session: AsyncSession) -> list[UnsettledKeeperOpening]:
    """Find every live opening order whose fate nobody knows, also in rounds that are over."""
    found, settled = await _unknown_sends(session)
    requests = (
        await session.scalars(
            select(FuturesKeeperRequest).where(
                FuturesKeeperRequest.mode == "live",
                FuturesKeeperRequest.action == "open",
                FuturesKeeperRequest.first_sent_client_order_id.is_not(None),
                or_(
                    FuturesKeeperRequest.status.in_(("claimed", "venue_unknown")),
                    FuturesKeeperRequest.first_sent_client_order_id.in_(list(found)),
                ),
            )
        )
    ).all()
    for req in requests:
        cid = req.first_sent_client_order_id
        assert cid is not None
        sent = found.pop(cid, None)
        if not _knows_fate(req) and cid not in settled:
            found[cid] = _with_request(req, sent)
    return sorted(found.values(), key=lambda item: (item.sent_at, item.client_order_id))


async def unsettled_live_keeper_openings(
    session: AsyncSession,
) -> list[UnsettledKeeperOpening]:
    """Discover every live keeper opening (manual and strategy) that may still change something.

    Args:
        session: Caller-owned database session.

    Returns:
        Unified, deduplicated list of unsettled live openings sorted oldest first. A round
        with a stored end isn't in it, because nothing can be left of it.
    """
    return [item for item in await _unknown_live_openings(session) if item.ended_at is None]


async def unknown_live_keeper_openings_to_page(
    session: AsyncSession,
    *,
    now: datetime,
    halt_latched: bool,
) -> list[UnsettledKeeperOpening]:
    """Select unsettled live keeper openings that require a safety-critical owner page.

    Pages immediately for any explicit ``venue_unknown`` manual open, immediately for
    any unsettled live keeper opening while a live halt is latched, and after
    ``SETTLE_TIME`` for any unanswered live opening outside a halt. The end of the round
    doesn't hide an opening whose result is unknown. It is news for another hour, as for
    the heartbeat of the loop.

    Args:
        session: Caller-owned database session.
        now: Reference aware UTC timestamp.
        halt_latched: Whether a live halt episode is currently active.

    Returns:
        Unsettled openings eligible for deduplicated owner paging.
    """
    reference = now.astimezone(UTC)
    news = (
        item
        for item in await _unknown_live_openings(session)
        if item.ended_at is None or reference - item.ended_at < NEWS_TIME
    )
    return [
        item
        for item in news
        if item.request_status == "venue_unknown"
        or halt_latched
        or reference - item.sent_at >= SETTLE_TIME
    ]


async def _latest_env_proof_row(
    session: AsyncSession,
    wallet_public_id: str,
    environment: KeeperRequestEnvironment,
) -> NativeAccountIdentityProof | None:
    """Return the newest identity proof row within one wallet and environment."""
    return await session.scalar(
        select(NativeAccountIdentityProof)
        .where(
            NativeAccountIdentityProof.wallet_public_id == wallet_public_id,
            NativeAccountIdentityProof.exchange == ExchangeEnum.KRAKEN_FUTURES.value,
            NativeAccountIdentityProof.mode == "live",
            NativeAccountIdentityProof.environment == environment,
        )
        .order_by(
            NativeAccountIdentityProof.family_sequence.desc(),
            NativeAccountIdentityProof.id.desc(),
        )
        .limit(1)
    )


async def _bind_proof_row(
    session: AsyncSession, proof_row: NativeAccountIdentityProof
) -> KeeperAccountBinding:
    """Verify and project one stored identity proof row into a :class:`KeeperAccountBinding`."""
    try:
        bound = await get_bound_native_account_identity(session, proof_row.public_id)
    except NativeAccountIdentityBindingError as exc:
        raise KeeperRequestValidationError(
            REQUEST_INVALID_IDENTITY,
            "stored Kraken Futures native account identity proof failed verification",
        ) from exc
    return KeeperAccountBinding.from_identity_proof(bound.public_id, bound.payload)


async def _read_proven_binding(
    session: AsyncSession,
    wallet_public_id: str,
    environment: KeeperRequestEnvironment | None,
    *,
    preferred_credential: WalletCredential | None = None,
) -> KeeperAccountBinding:
    """Rebuild the newest proof of the account that a key of the wallet belongs to."""
    if environment is not None:
        proof_row = await _latest_env_proof_row(session, wallet_public_id, environment)
        if proof_row is None:
            raise KeeperRequestValidationError(
                REQUEST_INVALID_IDENTITY,
                "no verified Kraken Futures native account identity proof exists for this wallet",
            )
        return await _bind_proof_row(session, proof_row)
    candidates: list[tuple[NativeAccountIdentityProof, KeeperAccountBinding]] = []
    for env in ("production", "demo"):
        row = await _latest_env_proof_row(session, wallet_public_id, env)
        if row is not None:
            candidates.append((row, await _bind_proof_row(session, row)))
    if not candidates:
        raise KeeperRequestValidationError(
            REQUEST_INVALID_IDENTITY,
            "no verified Kraken Futures native account identity proof exists for this wallet",
        )
    if preferred_credential is not None:
        target = (preferred_credential.public_id, preferred_credential.timestamp.astimezone(UTC))
        for _, binding in candidates:
            if (binding.credential_public_id, binding.credential_timestamp) == target:
                return binding
    _, newest = max(candidates, key=lambda item: (item[0].observed_at.astimezone(UTC), item[0].id))
    return newest


async def resolve_credential_binding(
    session: AsyncSession, wallet_public_id: str, credential: KeeperCredential
) -> KeeperAccountBinding:
    """Find out which Kraken account the key belongs to that an executor has loaded.

    The database may hold a newer key by now. An order is signed with the loaded one, so only
    a proof that was made with exactly this one counts. The executor stores it when it starts.

    Args:
        session: Caller-owned database session.
        wallet_public_id: Wallet of the executor.
        credential: Environment and exact revision of the loaded key.

    Returns:
        Verified :class:`KeeperAccountBinding` of the loaded key.

    Raises:
        KeeperRequestValidationError: When there is no such proof, or it conflicts with the
            account that the wallet has belonged to from the start.
    """
    wallet = canonical_uuid(wallet_public_id, "wallet_public_id")
    binding = await _read_proven_binding(session, wallet, credential.environment)
    if binding.credential != credential:
        raise KeeperRequestValidationError(
            REQUEST_INVALID_IDENTITY,
            "the newest native identity proof was made with another key than the loaded one",
        )
    return binding


async def _resolve_single_live_credential(
    session: AsyncSession, wallet_public_id: str | None
) -> WalletCredential:
    """Resolve the single active Kraken Futures credential for ``wallet_public_id``."""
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
    return credentials[0]


async def resolve_single_live_wallet_id(
    session: AsyncSession, wallet_public_id: str | None = None
) -> str:
    """Resolve the canonical wallet UUID holding the single active Kraken Futures credential.

    Args:
        session: Caller-owned database session.
        wallet_public_id: Optional target wallet UUID.

    Returns:
        Canonical wallet UUID owning the active Kraken Futures credential.
    """
    return (await _resolve_single_live_credential(session, wallet_public_id)).wallet_public_id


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
    credential = await _resolve_single_live_credential(session, wallet_public_id)
    binding = await _read_proven_binding(session, credential.wallet_public_id, environment)
    if (
        binding.credential_public_id != credential.public_id
        or binding.credential_timestamp != credential.timestamp.astimezone(UTC)
    ):
        raise KeeperRequestValidationError(
            REQUEST_INVALID_IDENTITY,
            "Kraken Futures credential rotated since the latest verified native identity proof",
        )
    return binding


async def resolve_live_keeper_exit_binding(
    session: AsyncSession,
    *,
    wallet_public_id: str | None = None,
    environment: KeeperRequestEnvironment | None = None,
) -> KeeperAccountBinding:
    """Resolve the wallet's latest verified account binding for reduce-only ``flat`` exits.

    Unlike opening a new live test, recording an account-scoped reduce-only exit or flat
    cutoff remains allowed when the active credential rotated without a fresh proof row
    yet: the keeper loop still requires the loaded key to prove the same
    ``(wallet_public_id, native_account_id, environment)`` before sending any close order.

    Args:
        session: Caller-owned database session.
        wallet_public_id: Optional local wallet UUID; when omitted, requires exactly
            one active Kraken Futures wallet.
        environment: Optional explicit ``production`` or ``demo`` filter.

    Returns:
        Latest verified :class:`KeeperAccountBinding` for the wallet.

    Raises:
        KeeperRequestValidationError: When no active wallet/credential or no verified
            native account identity proof exists for the wallet.
    """
    credential = await _resolve_single_live_credential(session, wallet_public_id)
    return await _read_proven_binding(
        session,
        credential.wallet_public_id,
        environment,
        preferred_credential=credential,
    )
