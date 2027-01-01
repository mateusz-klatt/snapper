"""Reads and writes behind the live loss halt, inside the caller's transaction.

Every transaction that touches these tables reads ``live_loss_anchors`` first,
which is the order migration 0084 locks them in on a downgrade. Writers hold
the live halt writer lock, so a sample, a seal, a confirmation and a reset
never interleave.

Funding is scoped to the Kraken account and ledger ID, matching the unique
index and each version's lookup key. Pending funding must be visible to the
wallet guarding the account even if another wallet originally observed it.
The operator correction also verifies the recorded wallet as provenance
before it changes the classification of an explicitly reviewed result.
"""

from collections.abc import Collection
from collections.abc import Iterable
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from typing import Final
from uuid import UUID
from uuid import uuid7

from loguru import logger
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy import tuple_
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.json_types import JsonObject
from snapper.core.live_loss_risk import BREACH_WINDOW
from snapper.core.live_loss_risk import CLOCK_SKEW
from snapper.core.live_loss_risk import LEDGER_OVERLAP
from snapper.core.live_loss_risk import LIVE_WALLET_LOSS_LIMIT_EUR
from snapper.core.live_loss_risk import FundingClaim
from snapper.core.live_loss_risk import effective_loss_limit
from snapper.core.live_loss_risk import funding_value_eur
from snapper.core.live_loss_risk import loss_eur
from snapper.core.live_loss_risk import outage_stage
from snapper.core.live_loss_risk import pending_incoming_eur
from snapper.core.live_loss_risk import staking_allowance
from snapper.core.live_wallet_risk import SETTLEMENT_CURRENCY
from snapper.core.live_wallet_risk import WalletMarginSize
from snapper.data.live_loss_rewards import evidenced_rewards
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.live_wallet_store import live_kraken_wallet_ids
from snapper.data.models import LiveLossAnchor
from snapper.data.models import LiveLossFunding
from snapper.data.models import LiveLossOutage
from snapper.data.models import LiveLossSample
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import Setting
from snapper.data.models import where_current_revision
from snapper.data.repository import Scd2UpsertSpec
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import upsert_scd2
from snapper.data.repository import where_open_setting
from snapper.infrastructure.security.encryption import decrypt_if_encrypted
from snapper.messaging.infrastructure.publisher import SequenceTracker

_SEQUENCE: Final[str] = "live_loss"
FUNDING_UNVALUED: Final[str] = "funding_unvalued"


def _listed(value: object) -> list[object]:
    """Read a stored JSON list, or nothing."""
    return value if isinstance(value, list) else []


class LiveLossClockError(RuntimeError):
    """This host's clock lags a stored version by more than the allowed skew."""


def require_clock(clock: StoreClock, recorded: datetime) -> None:
    """Refuse to version a row that this host's clock places in the future.

    Up to the allowed skew the new version simply starts where the old one
    did. Beyond it the clock is wrong, so nothing is written: the sample is
    dropped and an admin request is unavailable.

    Args:
        clock: Event time of this transaction.
        recorded: Start of the version to replace.

    Raises:
        LiveLossClockError: When the version starts more than the skew later.
    """
    if recorded - clock.now > CLOCK_SKEW:
        raise LiveLossClockError(
            f"Host clock {clock.now.isoformat()} lags a stored version from {recorded.isoformat()}"
        )


@dataclass(frozen=True, slots=True)
class StoreClock:
    """Event time and provenance shared by every row of one transaction."""

    now: datetime
    tracker: SequenceTracker

    def columns(self) -> dict[str, str | int | datetime]:
        """Return the temporal columns of one new append-only row.

        Returns:
            Session, sequence and event time.
        """
        return {
            "session_id": self.tracker.session_id,
            "sequence_id": self.tracker.next_sequence(_SEQUENCE),
            "timestamp": self.now,
        }


@dataclass(frozen=True, slots=True)
class LossPosition:
    """Where one account stands against its anchor, from stored rows.

    Attributes:
        anchor: Open anchor of the wallet and account.
        sample: Newest valid sample of the account, if any.
        pending: All unconfirmed funding deducted from equity, oldest first.
        limit: Loss limit in force.
        last_breach: Newest breaching sample of this budget.
        unresolved_since: First breach, possible breach or unvalued inflow since valid clearance.
        disputed: Whether invalid evidence after the last valid sample obscures its loss.
        rewards: Ledger IDs of credits backed by matching Kraken staking receipts.
    """

    anchor: LiveLossAnchor
    sample: LiveLossSample | None
    pending: Sequence[LiveLossFunding]
    limit: Decimal
    last_breach: LiveLossSample | None
    unresolved_since: datetime | None
    disputed: bool
    rewards: frozenset[str] = frozenset()

    @property
    def recorded_rewards(self) -> frozenset[str]:
        """Read earlier acceptances that still have matching native evidence.

        Returns:
            Previously accepted IDs that still belong to this account's pending credits.
        """
        evidence = (self.sample.evidence if self.sample else None) or {}
        prior = evidence.get("small_staking_rewards")
        return self.rewards.intersection(prior) if isinstance(prior, list) else frozenset()

    def small_rewards(
        self, now: datetime, *, reading: LiveLossSample | None = None
    ) -> frozenset[str]:
        """Check the budget-wide staking allowance, preserving independent deadlines.

        Args:
            now: Time of the decision.
            reading: New valid sample before it replaces the stored one.

        Returns:
            Credits that fit the allowance, oldest first. Previously accepted
            credits retain their stored high water during price gaps. Outage
            and disputed loss checks apply independently.
        """
        sample = reading or self.sample
        if not self.rewards or sample is None:
            return frozenset()
        prior = self.recorded_rewards
        fresh = (reading is not None or not self.disputed) and outage_stage(
            sample.requested_at, now
        ) == "none"
        prices = sample_prices(sample)
        prices[SETTLEMENT_CURRENCY] = Decimal(1)
        claims = []
        for row in self.pending:
            if row.ledger_id not in self.rewards or sample.timestamp < row.detected_at:
                continue
            price = prices.get(row.asset)
            if price is not None and (not price.is_finite() or price <= 0):
                continue
            if row.ledger_id in prior or (fresh and price is not None):
                claims.append((row.ledger_id, marked_funding(row, prices)))
        return staking_allowance(claims)

    def funding_for_review(self, now: datetime) -> list[LiveLossFunding]:
        """List entries that block exposure and keep their original review deadlines.

        Args:
            now: Time of the decision.

        Returns:
            Pending entries requiring review, oldest first. Loss still uses every entry.
        """
        accepted = self.small_rewards(now)
        return [row for row in self.pending if row.ledger_id not in accepted]

    @property
    def loss(self) -> Decimal | None:
        """Return the loss of the newest valid sample against the open anchor.

        Returns:
            The loss, or None without a sample or with incoming funds of unknown value.
        """
        sample = self.sample
        if self.disputed or sample is None or sample.equity_eur is None:
            return None
        prices = sample_prices(sample)
        pending_in = pending_incoming_eur(
            marked_funding(row, prices if sample.timestamp >= row.detected_at else {})
            for row in self.pending
        )
        if pending_in is None:
            return None
        return loss_eur(Decimal(self.anchor.equity_eur), Decimal(sample.equity_eur), pending_in)

    @property
    def seen_at(self) -> datetime:
        """Return when the account was last seen. The anchor itself was a valid sample.

        Returns:
            Start of the newest valid sample.
        """
        return self.anchor.budget_started_at if self.sample is None else self.sample.requested_at

    @property
    def outage_id(self) -> str:
        """Identify the outage that follows the last valid sample.

        Returns:
            Public ID of that sample.
        """
        return self.anchor.sample_id if self.sample is None else self.sample.public_id

    def recent_breach(self, now: datetime) -> bool:
        """Check for a breaching sample that a second one could still confirm.

        Args:
            now: Evaluation time.

        Returns:
            Whether the breach window is open.
        """
        return self.last_breach is not None and now - self.last_breach.requested_at <= BREACH_WINDOW


def sample_prices(sample: LiveLossSample | None) -> dict[str, Decimal]:
    """Read the latest balance evidence for funding valuation and status.

    Args:
        sample: Stored reading, if available.

    Returns:
        EUR marks including pending funding in assets no longer held.
    """
    evidence = None if sample is None else sample.evidence
    other = None if evidence is None else evidence.get("other_prices_eur")
    prices = {
        asset: Decimal(str(price))
        for asset, price in (other.items() if isinstance(other, dict) else ())
    }
    return prices | {
        asset: Decimal(str(item["price_eur"]))
        for asset, item in sample_holdings(sample).items()
        if item["price_eur"] is not None and not item.get("stale")
    }


def sample_read_window(sample: LiveLossSample) -> tuple[datetime, datetime]:
    """Bracket a balance read by both clocks, even after a backward step.

    Args:
        sample: Stored balance evidence.

    Returns:
        The ordered read bounds, widened by the allowed clock skew.
    """
    start, end = sorted((sample.requested_at, sample.timestamp))
    return start - CLOCK_SKEW, end + CLOCK_SKEW


def sample_holdings(sample: LiveLossSample | None) -> dict[str, JsonObject]:
    """Read the latest balance evidence for funding valuation and status.

    Args:
        sample: Stored reading, if available.

    Returns:
        Stored evidence by asset.
    """
    evidence = None if sample is None else sample.evidence
    held = None if evidence is None else evidence["holdings"]
    return {
        asset: item
        for asset, item in (held.items() if isinstance(held, dict) else ())
        if isinstance(item, dict)
    }


def marked_funding(row: LiveLossFunding, prices: dict[str, Decimal]) -> FundingClaim:
    """Value pending funding using the same evidence at sampling, admission and reset.

    Args:
        row: Pending ledger entry.
        prices: Sample prices in EUR per unit.

    Returns:
        The claim including its stored valuation and the latest mark.
    """
    price = prices.get(row.asset)
    current = None if price is None else funding_value_eur(Decimal(row.amount), price)
    return funding_claim(row, current_eur=current)


def funding_claim(
    row: LiveLossFunding,
    *,
    current_eur: Decimal | None = None,
    before_anchor: bool = False,
) -> FundingClaim:
    """Express a stored entry for the valuation rules.

    Args:
        row: Stored funding entry.
        current_eur: Signed value at the current mark, if known.
        before_anchor: Whether the sealed balance may already include the entry.

    Returns:
        The entry with its known values.
    """
    return FundingClaim(
        asset=row.asset,
        amount=Decimal(row.amount),
        detected_eur=None if row.detected_eur is None else Decimal(row.detected_eur),
        current_eur=current_eur,
        before_anchor=before_anchor,
    )


async def read_loss_limit(session: AsyncSession) -> Decimal:
    """Read the limit in force. A missing, invalid or unreadable value means 50.

    Args:
        session: Caller-owned session.

    Returns:
        The loss limit.
    """
    try:
        async with session.begin_nested():
            row = (
                await session.execute(
                    select(Setting.value, Setting.is_encrypted).where(
                        *where_open_setting(LIVE_WALLET_LOSS_LIMIT_EUR)
                    )
                )
            ).one_or_none()
            value = None if row is None else decrypt_if_encrypted(row[0], row[1])
    except Exception as exc:
        logger.error("Loss limit unreadable, using the default: {}", type(exc).__name__)
        value = None
    return effective_loss_limit(value)


async def open_anchors(session: AsyncSession) -> Sequence[LiveLossAnchor]:
    """Load the open anchor of every wallet and account.

    Args:
        session: Caller-owned session.

    Returns:
        Open anchors, oldest first.
    """
    rows = await session.scalars(
        select(LiveLossAnchor)
        .where(where_current_revision(LiveLossAnchor.known_to))
        .order_by(LiveLossAnchor.id)
    )
    return rows.all()


async def current_anchors(session: AsyncSession) -> list[LiveLossAnchor]:
    """Select only active wallets on their latest identified Kraken account.

    Args:
        session: Caller-owned session.

    Returns:
        Current anchors, retaining an active wallet when its sample evidence is missing.
    """
    return (await partition_anchors(session)).current


@dataclass(frozen=True, slots=True)
class AnchorPartition:
    """Open budgets as an owner reset sees them.

    Attributes:
        current: Budgets of live wallets on the account of their newest sample.
        orphaned: Budgets a reset closes: those of wallets that are no longer live, and
            displaced budgets that the owner named.
        displaced: Budgets of live wallets whose newest sample names another account. That
            sample can come from a key that was replaced by mistake, so a reset closes such a
            budget only when the owner names its anchor ID.
    """

    current: list[LiveLossAnchor]
    orphaned: list[LiveLossAnchor]
    displaced: list[LiveLossAnchor]


async def partition_anchors(
    session: AsyncSession, release: Collection[str] = ()
) -> AnchorPartition:
    """Split open budgets into current, orphaned and displaced budgets for an owner reset.

    Args:
        session: Caller-owned session.
        release: Anchor IDs of displaced budgets that the owner asked to close.

    Returns:
        The partition, each list oldest first.
    """
    anchors = await open_anchors(session)
    active = set(await live_kraken_wallet_ids(session)) if anchors else set()
    partition = AnchorPartition([], [], [])
    for anchor in anchors:
        if anchor.wallet_id not in active:
            partition.orphaned.append(anchor)
            continue
        newest = await LiveLossStore(session, anchor.wallet_id).newest_sample()
        if newest is None or newest.account_id == anchor.account_id:
            partition.current.append(anchor)
        elif anchor.anchor_id in release:
            partition.orphaned.append(anchor)
        else:
            partition.displaced.append(anchor)
    return partition


@dataclass(frozen=True, slots=True)
class LiveLossStore:
    """Session-bound access to the loss evidence of one live wallet."""

    session: AsyncSession
    wallet_id: str

    async def lock_account(self, account_id: str) -> None:
        """Take the reconciliation account fence before the halt writer lock.

        Reconciliation can take a shared halt lock while holding this fence.
        SQLite serializes both writers with its database write reservation.

        Args:
            account_id: Canonical account identity reported by Kraken.
        """
        if self.session.get_bind().dialect.name == "postgresql":
            await begin_scd2_write(self.session)
            await self.session.execute(
                text("SELECT pg_advisory_xact_lock(hashtext('execution_fence'), hashtext(:wid))"),
                {"wid": account_id},
            )

    async def has_other_account_anchor(self, account_id: str) -> bool:
        """Check whether another wallet already protects this account with a budget.

        Args:
            account_id: Account identity reported by Kraken.

        Returns:
            Whether the account has another wallet's open anchor.
        """
        return (
            await self.session.scalar(
                select(LiveLossAnchor.id)
                .where(
                    LiveLossAnchor.account_id == account_id,
                    LiveLossAnchor.wallet_id != self.wallet_id,
                    where_current_revision(LiveLossAnchor.known_to),
                )
                .limit(1)
            )
        ) is not None

    async def anchor(self, account_id: str) -> LiveLossAnchor | None:
        """Read the open anchor of this wallet on one Kraken account.

        Args:
            account_id: Account identity reported by Kraken.

        Returns:
            The anchor, or None. Another account's anchor never counts.
        """
        return (
            await self.session.scalars(
                select(LiveLossAnchor).where(
                    LiveLossAnchor.wallet_id == self.wallet_id,
                    LiveLossAnchor.account_id == account_id,
                    where_current_revision(LiveLossAnchor.known_to),
                )
            )
        ).one_or_none()

    async def position(self, anchor: LiveLossAnchor) -> LossPosition:
        """Load where an anchored account stands.

        Args:
            anchor: Open anchor of this wallet.

        Returns:
            The newest evidence about the account.
        """
        valid = await self.last_valid(anchor.account_id)
        scope = (
            LiveLossSample.wallet_id == self.wallet_id,
            LiveLossSample.account_id == anchor.account_id,
            LiveLossSample.anchor_id.in_(
                select(LiveLossAnchor.anchor_id).where(
                    LiveLossAnchor.wallet_id == self.wallet_id,
                    LiveLossAnchor.account_id == anchor.account_id,
                    LiveLossAnchor.sample_id == anchor.sample_id,
                )
            ),
        )
        breach = await self.session.scalar(
            select(LiveLossSample)
            .where(*scope, LiveLossSample.breach)
            .order_by(LiveLossSample.id.desc())
            .limit(1)
        )
        cleared = (
            select(func.coalesce(func.max(LiveLossSample.id), 0))
            .where(
                LiveLossSample.wallet_id == self.wallet_id,
                LiveLossSample.account_id == anchor.account_id,
                LiveLossSample.valid,
                ~LiveLossSample.breach,
            )
            .scalar_subquery()
        )
        unvalued = LiveLossSample.invalid_reason == FUNDING_UNVALUED
        possible = LiveLossSample.evidence["possible_breach"].as_boolean().is_(True)
        unresolved_since, latest = (
            await self.session.execute(
                select(func.min(LiveLossSample.requested_at), func.max(LiveLossSample.id)).where(
                    *scope,
                    LiveLossSample.id > cleared,
                    LiveLossSample.breach | unvalued | possible,
                )
            )
        ).one()
        pending = await self.pending(anchor.account_id)
        return LossPosition(
            anchor,
            valid,
            pending,
            await read_loss_limit(self.session),
            breach,
            unresolved_since,
            disputed=latest is not None and latest > (valid.id if valid else 0),
            rewards=await evidenced_rewards(self.session, anchor, pending),
        )

    async def last_valid(self, account_id: str) -> LiveLossSample | None:
        """Read the newest valid sample of an account.

        Args:
            account_id: Account identity reported by Kraken.

        Returns:
            The sample, or None.
        """
        return (
            await self.session.scalars(
                select(LiveLossSample)
                .where(
                    LiveLossSample.wallet_id == self.wallet_id,
                    LiveLossSample.account_id == account_id,
                    LiveLossSample.valid,
                )
                .order_by(LiveLossSample.id.desc())
                .limit(1)
            )
        ).one_or_none()

    async def budget_reference(
        self, anchor: LiveLossAnchor, sample_id: str
    ) -> LiveLossSample | None:
        """Read a valid reference sample of the anchor's budget by its public ID.

        Args:
            anchor: Open anchor.
            sample_id: Public ID recorded with a funding entry.

        Returns:
            The sample, or None for a malformed ID or a missing, invalid,
            out-of-account or pre-budget sample.
        """
        try:
            reference_id = str(UUID(sample_id))
        except ValueError:
            return None
        start = (
            select(LiveLossSample.id)
            .where(LiveLossSample.public_id == anchor.sample_id)
            .scalar_subquery()
        )
        return await self.session.scalar(
            select(LiveLossSample).where(
                LiveLossSample.public_id == reference_id,
                LiveLossSample.wallet_id == self.wallet_id,
                LiveLossSample.account_id == anchor.account_id,
                LiveLossSample.valid,
                LiveLossSample.id >= start,
            )
        )

    async def seen_earn_debits(self, sample: LiveLossSample) -> frozenset[str]:
        """Collect the Earn debits that walks had read by a sample's commit.

        Keep the reference sample's own ledger evidence. Its walk follows
        the balance read, but a debit it sees may already be reflected in the
        balances. Keeping the debit pending when that ordering is unclear
        avoids treating an unproven credit as equity.

        Args:
            sample: Reference sample.

        Returns:
            Venue ledger IDs through that sample, within the ledger overlap.
        """
        rows = await self.session.scalars(
            select(LiveLossSample.evidence).where(
                LiveLossSample.wallet_id == self.wallet_id,
                LiveLossSample.account_id == sample.account_id,
                LiveLossSample.id <= sample.id,
                LiveLossSample.timestamp >= sample_read_window(sample)[0] - LEDGER_OVERLAP,
            )
        )
        return frozenset(
            str(ledger_id)
            for evidence in rows
            if evidence is not None
            for ledger_id in _listed(evidence.get("earn_debits"))
        )

    async def newest_sample(self) -> LiveLossSample | None:
        """Read the newest attempt that identified its account, valid or not.

        Returns:
            The sample, or None. Its account is the wallet's current one.
        """
        return (
            await self.session.scalars(
                select(LiveLossSample)
                .where(
                    LiveLossSample.wallet_id == self.wallet_id,
                    LiveLossSample.account_id.is_not(None),
                )
                .order_by(LiveLossSample.id.desc())
                .limit(1)
            )
        ).one_or_none()

    async def latest_attempt(self) -> LiveLossSample | None:
        """Read the latest attempt even if it failed before identifying the account.

        Returns:
            The newest attempt for the wallet, or None before sampling begins.
        """
        return await self.session.scalar(
            select(LiveLossSample)
            .where(LiveLossSample.wallet_id == self.wallet_id)
            .order_by(LiveLossSample.id.desc())
            .limit(1)
        )

    async def ledger_through(self, account_id: str) -> datetime | None:
        """Read up to when the account ledger is completely known.

        Args:
            account_id: Account identity reported by Kraken.

        Returns:
            End of the last complete read, or the anchor's one, or None.
        """
        anchor = await self.anchor(account_id)
        stored = await self.session.scalar(
            select(LiveLossSample.ledger_through)
            .where(
                LiveLossSample.wallet_id == self.wallet_id,
                LiveLossSample.account_id == account_id,
                LiveLossSample.ledger_through.is_not(None),
            )
            .order_by(LiveLossSample.id.desc())
            .limit(1)
        )
        return stored or (None if anchor is None else anchor.ledger_through)

    async def pending(self, account_id: str) -> Sequence[LiveLossFunding]:
        """Load the funding that waits for an admin.

        Args:
            account_id: Account identity reported by Kraken.

        Returns:
            Unconfirmed entries, oldest first.
        """
        rows = await self.session.scalars(
            select(LiveLossFunding)
            .where(
                LiveLossFunding.account_id == account_id,
                LiveLossFunding.state == "pending",
                where_current_revision(LiveLossFunding.known_to),
            )
            .order_by(LiveLossFunding.detected_at, LiveLossFunding.id)
        )
        return rows.all()

    async def has_funding_since(self, account_id: str, since: datetime) -> bool:
        """Check whether any funding entry turned up after a moment.

        Args:
            account_id: Account identity reported by Kraken.
            since: Exclusive lower bound of the detection time.

        Returns:
            Whether an entry of any state was detected later.
        """
        return (
            await self.session.scalar(
                select(LiveLossFunding.id)
                .where(
                    LiveLossFunding.account_id == account_id,
                    LiveLossFunding.detected_at > since,
                )
                .limit(1)
            )
        ) is not None

    async def current_wallet_funding(
        self, account_id: str, ledger_ids: Sequence[str]
    ) -> Sequence[LiveLossFunding]:
        """Find the wallet's current revisions for the selected ledger entries.

        Args:
            account_id: Account identity reported by Kraken.
            ledger_ids: Ledger entries under operator review.

        Returns:
            Matching revisions in ledger ID order.
        """
        rows = await self.session.scalars(
            select(LiveLossFunding)
            .where(
                LiveLossFunding.wallet_id == self.wallet_id,
                LiveLossFunding.account_id == account_id,
                LiveLossFunding.ledger_id.in_(ledger_ids),
                where_current_revision(LiveLossFunding.known_to),
            )
            .order_by(LiveLossFunding.ledger_id)
        )
        return rows.all()

    async def known_ledger_ids(self, account_id: str, ledger_ids: Iterable[str]) -> set[str]:
        """Find the ledger entries that are already stored.

        Args:
            account_id: Account identity reported by Kraken.
            ledger_ids: IDs of the entries just read.

        Returns:
            The stored subset.
        """
        rows = await self.session.scalars(
            select(LiveLossFunding.ledger_id).where(
                LiveLossFunding.account_id == account_id,
                LiveLossFunding.ledger_id.in_(list(ledger_ids)),
                where_current_revision(LiveLossFunding.known_to),
            )
        )
        return set(rows)

    async def claimed_since(self, account_id: str, since: datetime) -> bool:
        """Check claims for this account, including an unknown identity as possible exposure.

        Args:
            account_id: Kraken account whose exposure is at risk.
            since: Inclusive lower bound allowing for clock skew.

        Returns:
            Whether a new or still unresolved send exists.
        """
        details = await self.session.scalars(
            select(LiveWalletReservationFact.detail).where(
                LiveWalletReservationFact.wallet_id == self.wallet_id,
                LiveWalletReservationFact.fact == "started",
                LiveWalletReservationFact.recorded_at >= since,
            )
        )
        if any(not detail or detail.get("account_id") in (None, account_id) for detail in details):
            return True
        wallet = LiveWalletStore(self.session, self.wallet_id)
        return any(
            item.send is not None and item.send.account_id == account_id
            for item in (await wallet.reservations()).values()
        )

    async def may_have_orders_or_margin(self) -> bool:
        """Check the wallet's own records for working orders, sends and margin positions.

        The wallet reconciliation already reads Kraken's open orders and
        positions, so the loss sample does not read them again.

        Returns:
            True also when the last account snapshot is missing, stale or failed.
        """
        store = LiveWalletStore(self.session, self.wallet_id)
        if any(item.send is not None for item in (await store.reservations()).values()):
            return True
        try:
            snapshot = await store.fresh_snapshot()
        except ValueError:
            return True
        return snapshot.evidence.shows_open_orders or any(
            size != WalletMarginSize() for size in snapshot.evidence.margin.values()
        )

    async def outage_steps(self, position: LossPosition) -> set[str]:
        """Read which steps of an outage already happened in the current budget.

        A re-anchor on the outage's own sample starts a budget with no step.

        Args:
            position: Where the account stands.

        Returns:
            Any of ``blind`` and ``latched``.
        """
        rows = await self.session.scalars(
            select(LiveLossOutage.step).where(
                LiveLossOutage.sample_id == position.outage_id,
                LiveLossOutage.budget_id == position.anchor.sample_id,
            )
        )
        return set(rows)

    async def write_anchor(
        self, account_id: str, values: dict[str, object], clock: StoreClock
    ) -> LiveLossAnchor:
        """Close the open anchor version, if any, and insert its successor.

        Args:
            account_id: Account identity reported by Kraken.
            values: Every other anchor column.
            clock: Event time and provenance.

        Returns:
            The new open version.
        """
        result = await upsert_scd2(
            self.session,
            Scd2UpsertSpec(
                model=LiveLossAnchor,
                match_filters=[
                    LiveLossAnchor.wallet_id == self.wallet_id,
                    LiveLossAnchor.account_id == account_id,
                ],
                bus_time=clock.now,
                decide=lambda _: {
                    "wallet_id": self.wallet_id,
                    "account_id": account_id,
                    "anchor_id": str(uuid7()),
                    **values,
                    "session_id": clock.tracker.session_id,
                    "sequence_id": clock.tracker.next_sequence(_SEQUENCE),
                },
                allow_insert=True,
                active_only=True,
            ),
        )
        assert result.row is not None
        return result.row

    async def confirm_funding(
        self, row: LiveLossFunding, confirmed_eur: Decimal, actor: str, clock: StoreClock
    ) -> None:
        """Close a pending entry and insert its confirmed successor.

        Args:
            row: Pending entry.
            confirmed_eur: Signed EUR value an admin confirmed.
            actor: Admin who confirmed it.
            clock: Event time and provenance.
        """
        await self._revise_funding(
            row, clock, {"state": "confirmed", "confirmed_eur": str(confirmed_eur), "actor": actor}
        )

    async def close_orphan_budget(
        self, anchor: LiveLossAnchor, pending: Sequence[LiveLossFunding], clock: StoreClock
    ) -> None:
        """Close the anchor and preserve funding as baseline for a future seal.

        The reset owns the writer lock. Keep each ledger ID current so an
        overlapping walk cannot classify it again under the next budget.
        """
        require_clock(clock, anchor.timestamp)
        anchor.known_to = max(clock.now, anchor.timestamp)
        for row in pending:
            await self._revise_funding(row, clock, {"state": "baseline"})

    async def mark_funding_baseline(
        self, row: LiveLossFunding, clock: StoreClock, *, actor: str | None = None
    ) -> None:
        """Version a pending posting as baseline after its classification is resolved.

        Args:
            row: Pending posting that requires no adjustment to the anchor.
            clock: Event time and provenance.
            actor: Operator attribution for a manual derivatives correction.
        """
        changes = {"state": "baseline"}
        if actor is not None:
            changes["actor"] = actor
        await self._revise_funding(row, clock, changes)

    async def raise_credit_value(
        self, row: LiveLossFunding, value: Decimal, clock: StoreClock
    ) -> None:
        """Keep the highest fresh credit valuation without restarting the funding deadline.

        Args:
            row: Open pending credit.
            value: Fresh EUR valuation in this sample.
            clock: Sample time and provenance.
        """
        if row.detected_eur is None or value > Decimal(row.detected_eur):
            await self._revise_funding(row, clock, {"state": "pending", "detected_eur": str(value)})

    async def _revise_funding(
        self, row: LiveLossFunding, clock: StoreClock, changes: dict[str, str]
    ) -> None:
        """Version a pending entry while retaining its ledger identity and detection time.

        A host clock up to the allowed skew behind the stored version, after
        a step back or across hosts, must neither drop a sample nor refuse a
        confirmation, so the new version never starts before the one it
        replaces. A larger lag fails closed, see :func:`require_clock`.
        """
        require_clock(clock, row.timestamp)
        kept = {
            column: getattr(row, column)
            for column in (
                "wallet_id",
                "account_id",
                "ledger_id",
                "entry_type",
                "subtype",
                "asset",
                "amount",
                "fee",
                "ledger_time",
                "detected_at",
                "detected_eur",
                "reference_sample_id",
            )
        }
        await upsert_scd2(
            self.session,
            Scd2UpsertSpec(
                model=LiveLossFunding,
                match_filters=[
                    LiveLossFunding.account_id == row.account_id,
                    LiveLossFunding.ledger_id == row.ledger_id,
                ],
                bus_time=max(clock.now, row.timestamp),
                decide=lambda _: {
                    **kept,
                    **changes,
                    "session_id": clock.tracker.session_id,
                    "sequence_id": clock.tracker.next_sequence(_SEQUENCE),
                },
                allow_insert=False,
                active_only=True,
            ),
        )


async def alertable_outages(session: AsyncSession, since: datetime) -> Sequence[LiveLossOutage]:
    """Load the recent outages that block new exposure.

    Args:
        session: Caller-owned session.
        since: Oldest outage still worth a page.

    Returns:
        One ``blind`` row per outage.
    """
    anchors = await current_anchors(session)
    identified = select(LiveLossSample.public_id).where(
        tuple_(LiveLossSample.wallet_id, LiveLossSample.account_id).in_(
            [(anchor.wallet_id, anchor.account_id) for anchor in anchors]
        )
    )
    rows = await session.scalars(
        select(LiveLossOutage).where(
            LiveLossOutage.step == "blind",
            LiveLossOutage.recorded_at >= since,
            LiveLossOutage.sample_id.in_(identified)
            | LiveLossOutage.sample_id.in_([anchor.sample_id for anchor in anchors]),
        )
    )
    return rows.all()


async def alertable_funding(session: AsyncSession) -> Sequence[LiveLossFunding]:
    """Load every funding entry that waits for an admin.

    Args:
        session: Caller-owned session.

    Returns:
        Pending entries, oldest first.
    """
    now = datetime.now(UTC)
    pending = []
    for anchor in await current_anchors(session):
        position = await LiveLossStore(session, anchor.wallet_id).position(anchor)
        pending.extend(position.funding_for_review(now))
    return sorted(pending, key=lambda row: row.id)
