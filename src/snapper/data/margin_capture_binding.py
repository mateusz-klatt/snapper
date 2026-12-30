"""Bind a Kraken cash capture to the exact account attempt and active revisions.

The observer reads once before contacting the venue. Inside the wallet writer it
reads again with pins and compares the entire binding before keeping evidence.
Neither read makes the capture a certified cut.
"""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from datetime import timedelta

from sqlalchemy import Select
from sqlalchemy import exists
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio.account_status import ACCOUNT_FRESHNESS_CEILING_S
from snapper.config.credentials import CredentialVersion
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import Execution
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import PortfolioReconciliationMethodConfig
from snapper.data.models import VenueAccountObservation
from snapper.data.models import VenueAccountState
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.models import is_open_ended_version
from snapper.data.models import where_current_revision


@dataclass(frozen=True, slots=True)
class MarginCaptureIdentity:
    """Identify the account state just written and the executor's loaded key."""

    wallet_public_id: str
    state_id: int
    session_id: str
    sequence_id: int
    credential: CredentialVersion


@dataclass(frozen=True, slots=True)
class MarginCaptureBinding:
    """Keep both physical revision IDs because public IDs survive replacements."""

    identity: MarginCaptureIdentity
    method_config_public_id: str
    method_config_revision_id: int
    state_public_id: str
    observation_id: int
    authoritative_until: datetime


async def margin_execution_tip(session: AsyncSession, wallet_public_id: str) -> int:
    """Read the exact immutable Spot execution prefix under the caller's wallet fence.

    Args:
        session: The transaction that will append the pending capture.
        wallet_public_id: Original wallet from the bound account state.

    Returns:
        Current maximum sequence, or zero when no fills have been committed.
    """
    tip = await session.scalar(
        select(func.max(Execution.scope_sequence)).where(
            Execution.wallet_public_id == wallet_public_id,
            Execution.exchange == "kraken",
            Execution.mode == "live",
        )
    )
    return int(tip or 0)


def _eligible(identity: MarginCaptureIdentity, now: datetime) -> bool:
    """Reject an invalid scope or clock before asking the database to interpret it."""
    key = identity.credential
    return (
        now.utcoffset() is not None
        and key.timestamp.utcoffset() is not None
        and type(identity.state_id) is int
        and identity.state_id > 0
        and type(identity.sequence_id) is int
        and identity.sequence_id > 0
        and bool(identity.session_id.strip())
        and (key.wallet_public_id, key.exchange, key.credential_type)
        == (identity.wallet_public_id, "kraken", "api_key_secret")
    )


def _unclosed_reservations(wallet: str) -> Select[str]:
    """Select outstanding reservation identities without decoding order details."""
    closed = exists().where(
        LiveWalletReservationFact.wallet_id == LiveWalletReservation.wallet_id,
        LiveWalletReservationFact.client_id == LiveWalletReservation.client_id,
        LiveWalletReservationFact.fact == "closed",
    )
    return select(LiveWalletReservation.client_id).where(
        LiveWalletReservation.wallet_id == wallet, ~closed
    )


async def _reservation_veto(
    session: AsyncSession, wallet: str, on_blocked: Callable[[frozenset[str]], None] | None
) -> bool:
    """Refuse outstanding reservations and optionally record the exact blocking set."""
    query = _unclosed_reservations(wallet)
    if on_blocked is None:
        return await session.scalar(select(query.exists())) is not False
    blockers = frozenset((await session.scalars(query)).all())
    if not blockers:
        return False
    on_blocked(blockers)
    return True


async def spot_reservation_clear_after_fill(
    session: AsyncSession, wallet_public_id: str, blockers: frozenset[str]
) -> bool:
    """Prove that a blocked capture can be retried after a filled reservation closed.

    The wallet writer records a settled fact only for a positive fill. The two
    conditions share one read snapshot, including any newly opened reservations.

    Args:
        session: Reader of committed wallet facts.
        wallet_public_id: Wallet whose capture was blocked.
        blockers: Exact unclosed reservation identities from that capture's veto.

    Returns:
        Whether the wallet is clear and a member of the blocking set has a
        settled fact and a close fact.
    """
    if not blockers:
        return False
    fact = LiveWalletReservationFact
    closed_fill = (
        select(fact.client_id)
        .where(
            fact.wallet_id == wallet_public_id,
            fact.client_id.in_(blockers),
            fact.fact.in_(("settled", "closed")),
        )
        .group_by(fact.client_id)
        .having(func.count() == 2)
        .exists()
    )
    clear = ~_unclosed_reservations(wallet_public_id).exists()
    return await session.scalar(select(clear & closed_fill)) is True


async def _configuration(
    session: AsyncSession, identity: MarginCaptureIdentity, pin: bool
) -> PortfolioReconciliationMethodConfig | None:
    """Require one current wallet, client revision and method before selecting the state."""
    config = PortfolioReconciliationMethodConfig
    query = (
        select(
            config,
            Wallet.is_paper,
            WalletCredential.public_id,
            WalletCredential.timestamp,
            WalletCredential.credential_type,
        )
        .join_from(config, Wallet, Wallet.public_id == config.wallet_public_id)
        .join_from(
            config, WalletCredential, WalletCredential.wallet_public_id == config.wallet_public_id
        )
        .where(
            config.wallet_public_id == identity.wallet_public_id,
            config.exchange == "kraken",
            config.mode == "live",
            WalletCredential.exchange == config.exchange,
            where_current_revision(Wallet.known_to),
            where_current_revision(WalletCredential.known_to),
            where_current_revision(config.known_to),
        )
        .execution_options(populate_existing=True)
        .limit(2)
    )
    if pin:
        query = query.with_for_update(read=True)
    rows = (await session.execute(query)).all()
    if len(rows) != 1:
        return None
    revision, paper, key_id, timestamp, kind = rows[0]
    key = identity.credential
    if (
        paper
        or revision.method != "margin_ledger_replay"
        or revision.wallet_public_id != identity.wallet_public_id
        or (key_id, timestamp, kind) != (key.public_id, key.timestamp, key.credential_type)
    ):
        return None
    return revision


async def _current_state(
    session: AsyncSession, identity: MarginCaptureIdentity, pin: bool
) -> VenueAccountState | None:
    """Reject duplicate active states even if only one matches the supplied row ID."""
    query = (
        select(VenueAccountState)
        .where(
            VenueAccountState.wallet_public_id == identity.wallet_public_id,
            VenueAccountState.exchange == "kraken",
            VenueAccountState.mode == "live",
            where_current_revision(VenueAccountState.known_to),
        )
        .execution_options(populate_existing=True)
        .limit(2)
    )
    if pin:
        query = query.with_for_update(read=True)
    rows = (await session.scalars(query)).all()
    if len(rows) != 1:
        return None
    state = rows[0]
    if (state.id, state.session_id, state.sequence_id) != (
        identity.state_id,
        identity.session_id,
        identity.sequence_id,
    ):
        return None
    return state


async def _same_attempt(session: AsyncSession, state: VenueAccountState) -> bool:
    """Require a single original poll with the same scope, payloads and provenance."""
    model = VenueAccountObservation
    query = (
        select(model)
        .where(
            model.wallet_public_id == state.wallet_public_id,
            model.exchange == state.exchange,
            model.mode == state.mode,
            model.timestamp == state.timestamp,
            model.session_id == state.session_id,
            model.sequence_id == state.sequence_id,
        )
        .execution_options(populate_existing=True)
        .limit(2)
    )
    rows = (await session.scalars(query)).all()
    if len(rows) != 1:
        return False
    attempt = rows[0]
    return (
        is_open_ended_version(attempt.known_to)
        and attempt.id == state.current_attempt_observation_id
        and attempt.id == state.balance_payload_source_observation_id
        and attempt.id == state.position_payload_source_observation_id
        and attempt.attempt_status == state.sync_status == "observed"
        and attempt.balance_status == state.balance_status == "observed"
        and attempt.position_status == state.position_status == "observed"
        and attempt.balance_observed_at == state.balance_observed_at
        and attempt.position_observed_at == state.position_observed_at
        and attempt.balances_json == state.balances_json
        and attempt.open_positions_json == state.open_positions_json
        and attempt.error is None
        and state.error is None
    )


def _deadline(
    identity: MarginCaptureIdentity,
    config: PortfolioReconciliationMethodConfig,
    state: VenueAccountState,
    now: datetime,
) -> datetime | None:
    """Bound authority by both observed components and both selected revisions."""
    balance = state.balance_observed_at
    position = state.position_observed_at
    until = state.authoritative_until
    if balance is None or position is None or until is None:
        return None
    if max(config.timestamp, identity.credential.timestamp) > min(
        balance, position, state.timestamp
    ):
        return None
    deadline = min(until, min(balance, position) + timedelta(seconds=ACCOUNT_FRESHNESS_CEILING_S))
    return deadline if max(balance, position, state.timestamp) <= now < deadline else None


async def load_margin_capture_binding(
    session: AsyncSession,
    identity: MarginCaptureIdentity,
    now: datetime,
    *,
    pin: bool = False,
    on_reservation_blocked: Callable[[frozenset[str]], None] | None = None,
) -> MarginCaptureBinding | None:
    """Verify one current Kraken account observation without writing or calling the venue.

    Args:
        session: Caller-owned session, inside live_wallet_writer when pinning.
        identity: Public credential and exact account poll from this executor cycle.
        now: Aware check time, sampled after acquiring any wallet fence.
        pin: Hold the credential, configuration and state until the caller finishes.
        on_reservation_blocked: Record the reservations that veto an otherwise
            valid, unpinned account observation.

    Returns:
        Evidence to compare across the capture, or None when it cannot be trusted.
    """
    if not _eligible(identity, now):
        return None
    if pin:
        try:
            await LiveWalletStore.open(
                session, identity.wallet_public_id, credential=identity.credential
            )
        except ValueError:
            return None
    config = await _configuration(session, identity, pin)
    if config is None:
        return None
    state = await _current_state(session, identity, pin)
    if state is None:
        return None
    deadline = _deadline(identity, config, state, now)
    if deadline is None or not await _same_attempt(session, state):
        return None
    on_blocked = None if pin else on_reservation_blocked
    if await _reservation_veto(session, identity.wallet_public_id, on_blocked):
        return None
    return MarginCaptureBinding(
        identity,
        config.public_id,
        config.id,
        state.public_id,
        state.current_attempt_observation_id,
        deadline,
    )
