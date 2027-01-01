"""Store keeper loss episodes and unreadable-risk intervals behind an opening fence."""

from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
from re import fullmatch
from typing import Literal
from typing import cast
from uuid import UUID

from sqlalchemy import Result
from sqlalchemy import cast as sql_cast
from sqlalchemy import delete
from sqlalchemy import literal
from sqlalchemy import null
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy import union_all
from sqlalchemy import update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.execution_route_authority import ExecutionClientSelection
from snapper.core.execution_route_authority import client_selection_digest
from snapper.core.futures_target_keeper import KeeperMode
from snapper.data.models import FuturesKeeperForeignPosition
from snapper.data.models import FuturesKeeperLossRound
from snapper.data.models import FuturesKeeperLossTrip
from snapper.data.models import FuturesKeeperLossUnknown
from snapper.data.models import NativeAccountIdentityProof
from snapper.data.models import UUIDColumn
from snapper.data.native_account_identity_store import get_bound_native_account_identity
from snapper.data.repository import Repository

_SCOPE_LOCK = text(
    "SELECT pg_advisory_xact_lock(hashtext('futures_keeper_loss'), hashtext(:scope))"
)


@dataclass(frozen=True, slots=True)
class KeeperLossTrip:
    """Immutable evidence of the first shared loss trip for one wallet and mode."""

    wallet_public_id: str
    mode: KeeperMode
    tripped_at: datetime
    result_usd: Decimal
    limit_usd: Decimal
    account_digest: str

    def __post_init__(self) -> None:
        """Validate the loss evidence and normalize its identity and clock.

        Raises:
            ValueError: If the identity, timestamp, or measured threshold is invalid.
        """
        object.__setattr__(self, "wallet_public_id", str(UUID(self.wallet_public_id)))
        if fullmatch("[0-9a-f]{64}", self.account_digest) is None:
            raise ValueError("A keeper loss trip requires a verified account digest")
        if self.tripped_at.utcoffset() is None:
            raise ValueError("A keeper loss trip requires a timezone-aware timestamp")
        object.__setattr__(self, "tripped_at", self.tripped_at.astimezone(UTC))
        if not (self.limit_usd.is_finite() and self.result_usd.is_finite()):
            raise ValueError("A keeper loss trip requires finite amounts")
        if self.limit_usd <= 0 or self.result_usd.copy_negate() < self.limit_usd:
            raise ValueError("A keeper loss trip requires a result at or below its loss limit")


@dataclass(frozen=True, slots=True)
class KeeperLossState:
    """Loss trip, last explicit reset and unreadable-risk onset for one scope."""

    trip: KeeperLossTrip | None
    last_trip_at: datetime | None = None
    reset_at: datetime | None = None
    baseline_usd: Decimal = Decimal(0)
    unknown_since: datetime | None = None
    account_digest: str | None = None
    account_mismatch: bool = False
    foreign_position_since: datetime | None = None

    @property
    def blocks_openings(self) -> bool:
        """Report whether a stored fact forbids every new opening of this wallet and mode.

        A loop replaces the stored flags with its own fresh evidence before it opens anything.
        A flag that stands after that comes from somebody else, so it counts until the next look.
        """
        return (
            self.trip is not None
            or self.account_mismatch
            or self.unknown_since is not None
            or self.foreign_position_since is not None
        )


@dataclass(frozen=True, slots=True)
class KeeperLossReset:
    """An explicit operator reset of one attributable loss trip."""

    wallet_public_id: str
    mode: KeeperMode
    tripped_at: datetime | None
    reset_at: datetime
    operator_public_id: str
    reason: str
    baseline_usd: Decimal


@dataclass(frozen=True, slots=True)
class KeeperLossNotice:
    """One current live keeper risk notice without account amounts."""

    wallet_public_id: str
    kind: KeeperLossNoticeKind
    since: datetime
    mode: KeeperMode = "live"
    round_public_id: str | None = None


type KeeperLossNoticeKind = Literal["trip", "unknown", "account", "round", "foreign_position"]


@dataclass(frozen=True, slots=True)
class KeeperLossObservation:
    """One reconciled look's round marks and finished rounds with missing P&L."""

    wallet_public_id: str
    mode: KeeperMode
    account_digest: str
    at: datetime
    open_losses: dict[str, Decimal]
    unknown_rounds: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class KeeperLossResetRequest:
    """Explicit target and audit reason for an operator's reset."""

    operator_public_id: str
    reason: str
    expected_trip_at: datetime | None
    accept_unknown_rounds: tuple[str, ...] = ()


class KeeperLossResetError(ValueError):
    """The requested keeper loss reset is unsafe or no longer applies."""


async def read_keeper_account_digest(
    session: AsyncSession, selection: ExecutionClientSelection
) -> str | None:
    """Reuse the actual executor startup proof for this exact public credential revision.

    Args:
        session: Session used to read the persisted startup proof.
        selection: Executor's exact public credential revision and route.

    Returns:
        The account and environment digest if the proof matches the selection.
    """
    row_id = await session.scalar(
        select(NativeAccountIdentityProof.public_id)
        .where(
            NativeAccountIdentityProof.client_selection_digest == client_selection_digest(selection)
        )
        .order_by(NativeAccountIdentityProof.family_sequence.desc())
        .limit(1)
    )
    if row_id is None:
        return None
    proof = await get_bound_native_account_identity(session, row_id)
    observation = proof.payload.observation
    if observation.client_selection != selection:
        return None
    return keeper_account_digest(observation.account_uid, selection.environment)


def keeper_account_digest(account_uid: str, environment: str) -> str:
    """Bind the account independently of credentials and distinguish Kraken environments.

    Args:
        account_uid: Native Kraken Futures account UUID.
        environment: Kraken Futures environment in which the account was observed.

    Returns:
        The stored account and environment digest.
    """
    material = f"snapper:futures-keeper-account:v1:{environment}:".encode()
    return sha256(material + UUID(account_uid).bytes).hexdigest()


async def lock_keeper_loss_scope(
    session: AsyncSession, wallet_public_id: str, mode: KeeperMode
) -> None:
    """Serialize a loss trip and opening claims for the same wallet and mode.

    The caller has already entered READ COMMITTED or reserved a SQLite write.
    The latter is sufficient to serialize both writers without an advisory lock.

    Args:
        session: Caller-owned write transaction.
        wallet_public_id: Identity of the futures keeper wallet.
        mode: Keeper mode, either live or dry run.
    """
    if session.get_bind().dialect.name == "postgresql":
        await session.execute(_SCOPE_LOCK, {"scope": f"{UUID(wallet_public_id)}:{mode}"})


def _to_trip(row: FuturesKeeperLossTrip) -> KeeperLossTrip:
    """Recover an exact Decimal loss trip from its stored audit fields.

    Args:
        row: The durable trip row.

    Returns:
        The first loss trip of the row's wallet and mode.
    """
    return KeeperLossTrip(
        wallet_public_id=row.wallet_public_id,
        mode=cast(KeeperMode, row.mode),
        tripped_at=row.tripped_at,
        result_usd=Decimal(row.result_usd),
        limit_usd=Decimal(row.limit_usd),
        account_digest=row.account_digest,
    )


async def _latest_episode(
    session: AsyncSession, wallet_public_id: str, mode: KeeperMode, *, reset_only: bool = False
) -> FuturesKeeperLossTrip | None:
    """Read the highest episode clock in the requested scope."""
    query = select(FuturesKeeperLossTrip).where(
        FuturesKeeperLossTrip.wallet_public_id == wallet_public_id,
        FuturesKeeperLossTrip.mode == mode,
    )
    if reset_only:
        query = query.where(FuturesKeeperLossTrip.reset_at.is_not(None))
    return await session.scalar(query.order_by(FuturesKeeperLossTrip.tripped_at.desc()).limit(1))


async def read_keeper_loss_state(
    session: AsyncSession, wallet_public_id: str, mode: KeeperMode
) -> KeeperLossState:
    """Read the scoped loss episode and unknown-risk interval, propagating read failures.

    Args:
        session: Open database session.
        wallet_public_id: Identity of the futures keeper wallet.
        mode: Keeper mode, either live or dry run.

    Returns:
        The scoped loss state, including reset evidence and the effective realized baseline.
    """
    wallet = str(UUID(wallet_public_id))
    row = await _latest_episode(session, wallet, mode)
    unknown = await session.get(FuturesKeeperLossUnknown, (wallet, mode))
    unknown_since = None if unknown is None else unknown.since
    account_mismatch = unknown is not None and unknown.account_mismatch
    foreign_since = (
        await session.scalar(
            select(FuturesKeeperForeignPosition.since).where(
                FuturesKeeperForeignPosition.wallet_public_id == wallet,
                FuturesKeeperForeignPosition.cleared_at.is_(None),
            )
        )
        if mode == "live"
        else None
    )
    if row is None:
        return KeeperLossState(
            None,
            unknown_since=unknown_since,
            account_mismatch=account_mismatch,
            foreign_position_since=foreign_since,
        )
    active = row.reset_at is None
    reset = await _latest_episode(session, wallet, mode, reset_only=True) if active else row
    return KeeperLossState(
        trip=_to_trip(row) if active else None,
        last_trip_at=row.tripped_at,
        reset_at=None if reset is None else reset.reset_at,
        baseline_usd=Decimal("0" if reset is None else reset.baseline_usd or "0"),
        unknown_since=unknown_since,
        account_digest=row.account_digest,
        account_mismatch=account_mismatch,
        foreign_position_since=foreign_since,
    )


async def insert_keeper_loss_trip(
    session: AsyncSession, trip: KeeperLossTrip, *, observed_reset_at: datetime | None = None
) -> KeeperLossTrip:
    """Insert a first current trip, or return the trip that already owns the scope.

    Args:
        session: Caller-owned transaction holding the wallet and mode fence.
        trip: The trip observed by the caller.
        observed_reset_at: Reset that established the baseline used for the loss observations.

    Returns:
        The active trip for the scope.

    Raises:
        KeeperLossResetError: If the proposed trip predates or used a different reset.
    """
    current = await _latest_episode(session, trip.wallet_public_id, trip.mode)
    if current is not None:
        if current.reset_at is None:
            return _to_trip(current)
        if current.account_digest != trip.account_digest:
            raise KeeperLossResetError("The loss observation belongs to another account")
        if trip.tripped_at <= current.reset_at:
            raise KeeperLossResetError("The loss observation predates the keeper's last reset")
    current_reset_at = None if current is None else current.reset_at
    if observed_reset_at != current_reset_at:
        raise KeeperLossResetError("The keeper's loss baseline changed during observation")
    insert = pg_insert if session.get_bind().dialect.name == "postgresql" else sqlite_insert
    statement = insert(FuturesKeeperLossTrip).values(
        wallet_public_id=trip.wallet_public_id,
        mode=trip.mode,
        tripped_at=trip.tripped_at,
        result_usd=str(trip.result_usd),
        limit_usd=str(trip.limit_usd),
        account_digest=trip.account_digest,
    )
    await session.execute(statement.on_conflict_do_nothing())
    row = await session.get_one(
        FuturesKeeperLossTrip, (trip.wallet_public_id, trip.mode, trip.tripped_at)
    )
    return _to_trip(row)


async def store_keeper_loss_reset(session: AsyncSession, reset: KeeperLossReset) -> None:
    """Set reset evidence exactly once under the same loss-scope fence.

    Args:
        session: Caller-owned transaction holding the wallet and mode fence.
        reset: Authorized reset and its settled realized baseline.
    """
    query = (
        update(FuturesKeeperLossTrip)
        .where(
            FuturesKeeperLossTrip.wallet_public_id == reset.wallet_public_id,
            FuturesKeeperLossTrip.mode == reset.mode,
            FuturesKeeperLossTrip.tripped_at == reset.tripped_at,
            FuturesKeeperLossTrip.reset_at.is_(None),
        )
        .values(
            reset_at=reset.reset_at,
            reset_operator_public_id=reset.operator_public_id,
            reset_reason=reset.reason,
            baseline_usd=str(reset.baseline_usd),
        )
        .returning(FuturesKeeperLossTrip.tripped_at)
    )
    (await session.execute(query)).scalar_one()


async def write_keeper_loss_unknown(
    session: AsyncSession,
    wallet_public_id: str,
    mode: KeeperMode,
    since: datetime | None,
    *,
    account_mismatch: bool = False,
) -> bool:
    """Start an unreadable-risk interval once, or clear it on recovery.

    Args:
        session: Caller-owned transaction holding the wallet and mode fence.
        wallet_public_id: The keeper wallet.
        mode: Live or dry-run keeper scope.
        since: First unreadable observation, or None to clear the interval.
        account_mismatch: Whether to page immediately for an account-binding failure.

    Returns:
        Whether the current interval actually changed.
    """
    wallet = str(UUID(wallet_public_id))
    if since is None:
        remove = (
            delete(FuturesKeeperLossUnknown)
            .where(
                FuturesKeeperLossUnknown.wallet_public_id == wallet,
                FuturesKeeperLossUnknown.mode == mode,
            )
            .returning(FuturesKeeperLossUnknown.wallet_public_id)
        )
        return await session.scalar(remove) is not None
    insert = pg_insert if session.get_bind().dialect.name == "postgresql" else sqlite_insert
    onset = (
        insert(FuturesKeeperLossUnknown)
        .values(wallet_public_id=wallet, mode=mode, since=since, account_mismatch=account_mismatch)
        .on_conflict_do_update(
            index_elements=["wallet_public_id", "mode"],
            set_={"since": since, "account_mismatch": account_mismatch},
            where=FuturesKeeperLossUnknown.account_mismatch != account_mismatch,
        )
        .returning(FuturesKeeperLossUnknown.wallet_public_id)
    )
    return await session.scalar(onset) is not None


async def _loss_round_rows(
    session: AsyncSession, wallet: str, mode: KeeperMode, round_ids: set[str]
) -> dict[str, FuturesKeeperLossRound]:
    """Load only the rounds named in the current look or explicit reset."""
    rows = (
        await session.scalars(
            select(FuturesKeeperLossRound).where(
                FuturesKeeperLossRound.wallet_public_id == wallet,
                FuturesKeeperLossRound.mode == mode,
                FuturesKeeperLossRound.round_public_id.in_(round_ids),
            )
        )
    ).all()
    return {row.round_public_id: row for row in rows}


async def write_keeper_foreign_position(
    session: AsyncSession, wallet_public_id: str, observed_at: datetime, *, present: bool
) -> None:
    """Store the episode independently of whether it still blocks openings."""
    wallet = str(UUID(wallet_public_id))
    if not present:
        await session.execute(
            update(FuturesKeeperForeignPosition)
            .where(
                FuturesKeeperForeignPosition.wallet_public_id == wallet,
                FuturesKeeperForeignPosition.cleared_at.is_(None),
                FuturesKeeperForeignPosition.since <= observed_at,
            )
            .values(cleared_at=observed_at)
        )
        return
    insert = pg_insert if session.get_bind().dialect.name == "postgresql" else sqlite_insert
    await session.execute(
        insert(FuturesKeeperForeignPosition)
        .values(wallet_public_id=wallet, since=observed_at)
        .on_conflict_do_nothing()
    )


async def record_keeper_loss_rounds(
    session: AsyncSession, observation: KeeperLossObservation
) -> dict[str, Decimal]:
    """Remember fresh marks and first unknown outcomes under the loss scope fence."""
    open_losses, unknown = observation.open_losses, set(observation.unknown_rounds)
    ids = open_losses.keys() | unknown
    rows = await _loss_round_rows(session, observation.wallet_public_id, observation.mode, ids)
    fallback: dict[str, Decimal] = {}
    for round_id in ids:
        row = rows.get(round_id)
        if row is None:
            row = FuturesKeeperLossRound(
                wallet_public_id=observation.wallet_public_id,
                mode=observation.mode,
                round_public_id=round_id,
                account_digest=observation.account_digest,
            )
            session.add(row)
        if row.account_digest == observation.account_digest:
            value = _observe_loss_round(row, observation, round_id in unknown)
            if value is not None:
                fallback[round_id] = value
    return fallback


def _observe_loss_round(
    row: FuturesKeeperLossRound, observation: KeeperLossObservation, unknown: bool
) -> Decimal | None:
    """Keep the freshest open loss and freeze the first unknown-outcome clock."""
    if unknown:
        row.unknown_at = row.unknown_at or observation.at
        if row.accepted_at is not None:
            return Decimal(0)
        return None if row.last_loss_usd is None else Decimal(row.last_loss_usd)
    if row.unknown_at is None and (row.marked_at is None or observation.at > row.marked_at):
        row.marked_at = observation.at
        row.last_loss_usd = str(observation.open_losses[row.round_public_id])
    return None


async def accepted_keeper_loss_rounds(
    session: AsyncSession, wallet: str, mode: KeeperMode, round_ids: set[str]
) -> set[str]:
    """Return previous audited acceptances for the listed unresolved rounds."""
    rows = await _loss_round_rows(session, wallet, mode, round_ids)
    return {round_id for round_id, row in rows.items() if row.accepted_at is not None}


async def accept_keeper_loss_rounds(
    session: AsyncSession, reset: KeeperLossReset, round_ids: set[str]
) -> None:
    """Audit the exact missing round outcomes selected by the operator.

    Raises:
        KeeperLossResetError: If any selected round is absent or was already accepted.
    """
    rows = await _loss_round_rows(session, reset.wallet_public_id, reset.mode, round_ids)
    if set(rows) != round_ids or any(row.unknown_at is None for row in rows.values()):
        raise KeeperLossResetError(
            "Run the keeper for one pass before accepting this finished round"
        )
    if any(row.accepted_at is not None for row in rows.values()):
        raise KeeperLossResetError("A selected finished round was already accepted")
    for row in rows.values():
        row.accepted_at = reset.reset_at
        row.accepted_by = reset.operator_public_id
        row.acceptance_reason = reset.reason


async def list_keeper_loss_notices(
    repository: Repository, now: datetime
) -> tuple[KeeperLossNotice, ...]:
    """Project active live trips and unreadable intervals that have lasted five minutes.

    Args:
        repository: Configured read repository.
        now: Time against which notice eligibility is measured.

    Returns:
        The wallet, kind and first time of each qualifying live notice.
    """
    no_round = sql_cast(null(), UUIDColumn())
    trips = select(
        FuturesKeeperLossTrip.wallet_public_id,
        literal("trip"),
        FuturesKeeperLossTrip.tripped_at,
        FuturesKeeperLossTrip.mode,
        no_round,
    ).where(
        FuturesKeeperLossTrip.reset_at.is_(None),
        FuturesKeeperLossTrip.tripped_at <= now,
    )
    unknown = select(
        FuturesKeeperLossUnknown.wallet_public_id,
        literal("unknown"),
        FuturesKeeperLossUnknown.since,
        FuturesKeeperLossUnknown.mode,
        no_round,
    ).where(
        ~FuturesKeeperLossUnknown.account_mismatch,
        FuturesKeeperLossUnknown.since <= now - timedelta(minutes=5),
        ~select(FuturesKeeperForeignPosition.wallet_public_id)
        .where(
            FuturesKeeperLossUnknown.mode == "live",
            FuturesKeeperForeignPosition.wallet_public_id
            == FuturesKeeperLossUnknown.wallet_public_id,
            FuturesKeeperForeignPosition.cleared_at.is_(None),
        )
        .exists(),
    )
    mismatches = select(
        FuturesKeeperLossUnknown.wallet_public_id,
        literal("account"),
        FuturesKeeperLossUnknown.since,
        FuturesKeeperLossUnknown.mode,
        no_round,
    ).where(FuturesKeeperLossUnknown.account_mismatch, FuturesKeeperLossUnknown.since <= now)
    rounds = select(
        FuturesKeeperLossRound.wallet_public_id,
        literal("round"),
        FuturesKeeperLossRound.unknown_at,
        FuturesKeeperLossRound.mode,
        FuturesKeeperLossRound.round_public_id,
    ).where(FuturesKeeperLossRound.unknown_at <= now)
    foreign_positions = select(
        FuturesKeeperForeignPosition.wallet_public_id,
        literal("foreign_position"),
        FuturesKeeperForeignPosition.since,
        literal("live"),
        no_round,
    ).where(FuturesKeeperForeignPosition.since <= now)
    async with repository.session() as session:
        rows: Result[str, str, datetime, str, str | None] = await session.execute(
            union_all(trips, unknown, mismatches, rounds, foreign_positions)
        )
        return tuple(
            KeeperLossNotice(
                wallet, cast(KeeperLossNoticeKind, kind), since, cast(KeeperMode, mode), round_id
            )
            for wallet, kind, since, mode, round_id in rows
        )
