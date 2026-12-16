"""Read and append live wallet evidence while the caller owns the wallet fence.

Reservations, their facts and account snapshots are append-only. The facts of a
reservation are ``started`` (the send claim), ``accepted`` (the first venue order
ID seen in any answer), ``terminal`` (Kraken's report), ``settled`` and
``closed``. A reservation without a ``closed`` fact counts.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from uuid import UUID

from sqlalchemy import ColumnElement
from sqlalchemy import and_
from sqlalchemy import exists
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from snapper.config.credentials import CredentialVersion
from snapper.core.json_types import JsonObject
from snapper.core.live_order_risk import parse_live_risk_setting
from snapper.core.live_wallet_risk import LIVE_WALLET_SETTLEMENT_DELAY_SECONDS
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletReservation
from snapper.core.live_wallet_risk import WalletSend
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.core.live_wallet_risk import WalletTerminal
from snapper.core.live_wallet_risk import wallet_decimal
from snapper.core.types import ExchangeEnum
from snapper.data.live_wallet_fills import VENUE_ORDER_EVENT_TYPES
from snapper.data.live_wallet_fills import unresolved_late_acceptances
from snapper.data.models import Instrument
from snapper.data.models import LiveWalletObservation
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import Order
from snapper.data.models import Setting
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import where_current_revision
from snapper.data.repository_types import VenueEventInsertRow
from snapper.infrastructure.security.encryption import decrypt_if_encrypted

_SNAPSHOT_MAX_AGE = timedelta(seconds=90)
_VENUE = ExchangeEnum.KRAKEN
_REJECTION_QUEUED = "reject_queued"
_REJECTION_PUBLISHED = "reject_published"


class WalletAccountSharedError(ValueError):
    """Another live wallet already trades on the same Kraken account."""


class WalletAccountChangedError(ValueError):
    """The wallet's key names another account than its unresolved orders."""

    def __init__(self, client_ids: tuple[str, ...]) -> None:
        """Identify every open claim on a different account."""
        self.client_ids = client_ids
        super().__init__("Unresolved orders belong to another Kraken account")


class WalletCredentialChangedError(ValueError):
    """The venue client cannot act for the wallet's current credential revision."""


@dataclass(frozen=True)
class LiveWalletStore:
    """Session-bound access to one live Kraken wallet."""

    session: AsyncSession
    wallet_id: str

    @classmethod
    async def open(
        cls, session: AsyncSession, wallet_id: str, *, credential: CredentialVersion | None = None
    ) -> LiveWalletStore:
        """Require an active live wallet with one active Kraken credential.

        The first statement reads ``live_wallet_reservations``. Every transaction
        that uses the wallet tables therefore locks that table first, which is
        the order migration 0082 takes its exclusive locks in on a downgrade.

        Args:
            session: Session that holds the wallet fence.
            wallet_id: Canonical public ID of the wallet.
            credential: Exact client revision for operations that use venue evidence.

        Returns:
            The store for this wallet.
        """
        await session.execute(select(LiveWalletReservation.wallet_id).limit(1))
        store = cls(session, wallet_id)
        if credential is not None:
            await store._require_credential(credential)
        if not await session.scalar(select(_live_kraken_wallet(wallet_id))):
            raise ValueError("No active live Kraken wallet")
        return store

    async def _require_credential(self, credential: CredentialVersion) -> None:
        """Lock the matching revision so rotation cannot commit before the guarded write."""
        matching = await self.session.scalar(
            select(WalletCredential.public_id)
            .where(
                *_kraken_credential(self.wallet_id),
                WalletCredential.public_id == credential.public_id,
                WalletCredential.timestamp == credential.timestamp,
            )
            .with_for_update()
        )
        if matching is None:
            raise WalletCredentialChangedError(
                "Kraken wallet credential changed or is missing. Restart the executor."
            )

    async def setting(self, key: str) -> str:
        """Read a committed live policy within the admission transaction.

        Args:
            key: Setting key.

        Returns:
            The decrypted value.
        """
        result = await self.session.execute(
            select(Setting.value, Setting.is_encrypted).where(
                Setting.key == key, where_current_revision(Setting.known_to)
            )
        )
        value, is_encrypted = result.one()
        return decrypt_if_encrypted(value, is_encrypted)

    async def settlement_delay(self) -> timedelta:
        """Read how long after a venue report a snapshot starts to count as proof.

        Returns:
            The configured delay.
        """
        raw = await self.setting(LIVE_WALLET_SETTLEMENT_DELAY_SECONDS)
        return timedelta(
            seconds=float(parse_live_risk_setting(LIVE_WALLET_SETTLEMENT_DELAY_SECONDS, raw))
        )

    async def reservations(self, *, include_late: bool = False) -> dict[str, WalletReservation]:
        """Load every reservation that is not closed.

        Args:
            include_late: Include prematurely closed orders for operator release.

        Returns:
            Counted reservations keyed by client order ID.
        """
        closed = exists().where(
            LiveWalletReservationFact.wallet_id == LiveWalletReservation.wallet_id,
            LiveWalletReservationFact.client_id == LiveWalletReservation.client_id,
            LiveWalletReservationFact.fact == "closed",
        )
        counted = ~closed
        if include_late:
            counted = or_(
                counted,
                unresolved_late_acceptances()
                .where(
                    LiveWalletReservationFact.wallet_id == LiveWalletReservation.wallet_id,
                    LiveWalletReservationFact.client_id == LiveWalletReservation.client_id,
                )
                .exists(),
            )
        rows = await self.session.scalars(
            select(LiveWalletReservation).where(
                LiveWalletReservation.wallet_id == self.wallet_id,
                counted,
            )
        )
        reserved = {row.client_id: row for row in rows}
        facts: dict[str, dict[str, LiveWalletReservationFact]] = {key: {} for key in reserved}
        for fact in await self.session.scalars(
            select(LiveWalletReservationFact).where(
                LiveWalletReservationFact.wallet_id == self.wallet_id,
                LiveWalletReservationFact.client_id.in_(reserved),
            )
        ):
            facts[fact.client_id][fact.fact] = fact
        return {key: _reservation(row, facts[key]) for key, row in reserved.items()}

    async def has_claimable_reservation(self, client_id: str) -> bool:
        """Check the reservation before requesting any venue evidence.

        Args:
            client_id: Client order ID in this wallet.

        Returns:
            Whether the reservation exists with neither a send claim nor a closing fact.
        """
        reserved = exists().where(
            LiveWalletReservation.wallet_id == self.wallet_id,
            LiveWalletReservation.client_id == client_id,
        )
        used = exists().where(
            LiveWalletReservationFact.wallet_id == self.wallet_id,
            LiveWalletReservationFact.client_id == client_id,
            LiveWalletReservationFact.fact.in_(("started", "closed")),
        )
        return bool(await self.session.scalar(select(and_(reserved, ~used))))

    async def has_send_claim(self, client_id: str) -> bool:
        """Look up the permanent send claim, including already closed reservations.

        Args:
            client_id: Client order ID.

        Returns:
            Whether the order was ever claimed for sending.
        """
        return (
            await self.session.get(
                LiveWalletReservationFact, (self.wallet_id, client_id, "started")
            )
            is not None
        )

    async def send_claim(self, client_id: str) -> WalletSend | None:
        """Read the permanent send claim, even after a reservation closes.

        Args:
            client_id: Client order ID in this wallet.

        Returns:
            The claimed send details, or None without a send claim.
        """
        started = await self.session.get(
            LiveWalletReservationFact, (self.wallet_id, client_id, "started")
        )
        if started is None:
            return None
        return _wallet_send(started)

    async def has_acceptance(self, client_id: str) -> bool:
        """Check both wallet evidence and executor records for venue acceptance.

        Args:
            client_id: Client order ID in this wallet.

        Returns:
            Whether the venue ever named this order.
        """
        accepted = await self.session.get(
            LiveWalletReservationFact, (self.wallet_id, client_id, "accepted")
        )
        return accepted is not None or await self.has_venue_order(client_id)

    async def close_unsent(self, client_id: str) -> bool:
        """Close a reservation whose order provably never left.

        The send claim commits under the wallet fence before anything is sent,
        so under the same fence a missing claim proves that nothing was. The
        claim needs an open reservation, so no later frame can send either.

        Args:
            client_id: Client order ID.

        Returns:
            Whether the order was reserved and never claimed. It stays True once closed.
        """
        key = (self.wallet_id, client_id)
        if await self.session.get(LiveWalletReservation, key) is None or await self.has_send_claim(
            client_id
        ):
            return False
        if await self.session.get(LiveWalletReservationFact, (*key, "closed")) is None:
            self.record_fact(client_id, "closed", {"basis": "never_sent"})
        return True

    async def last_snapshot(self) -> WalletSnapshot | None:
        """Read the most recent attempt to observe the account.

        Returns:
            The snapshot, or None when there is none or the last attempt failed.
        """
        row = await self.session.scalar(
            select(LiveWalletObservation)
            .where(LiveWalletObservation.wallet_id == self.wallet_id)
            .order_by(LiveWalletObservation.id.desc())
            .limit(1)
        )
        if row is None or row.account_id is None or row.evidence is None:
            return None
        return WalletSnapshot(
            row.observed_at, row.account_id, WalletEvidence.from_document(row.evidence), row.spent
        )

    async def fresh_snapshot(self) -> WalletSnapshot:
        """Require the last attempt to be complete and recent.

        Returns:
            The snapshot a command writer may rely on.
        """
        snapshot = await self.last_snapshot()
        if snapshot is None:
            raise ValueError("The last wallet snapshot is missing or failed")
        if not timedelta(0) <= datetime.now(UTC) - snapshot.requested_at <= _SNAPSHOT_MAX_AGE:
            raise ValueError("Wallet snapshot is stale")
        return snapshot

    def record_snapshot(self, requested_at: datetime, snapshot: WalletSnapshot | None) -> None:
        """Append a complete snapshot, or a failed attempt that invalidates earlier ones.

        Args:
            requested_at: When the first venue read of this attempt began.
            snapshot: The complete snapshot, or None after any failure.
        """
        self.session.add(
            LiveWalletObservation(
                wallet_id=self.wallet_id,
                observed_at=requested_at,
                account_id=None if snapshot is None else snapshot.account_id,
                evidence=None if snapshot is None else snapshot.evidence.document(),
                spent=snapshot is not None and snapshot.spent,
            )
        )

    def record_fact(
        self,
        client_id: str,
        fact: str,
        detail: JsonObject | None = None,
        *,
        recorded_at: datetime | None = None,
    ) -> None:
        """Append one step in the life of a reservation.

        Args:
            client_id: Client order ID.
            fact: Ledger step or ``unusable_report`` for a terminal report without usable quantity.
            detail: Evidence for the step.
            recorded_at: When the evidence arrived, by default now.
        """
        self.session.add(
            LiveWalletReservationFact(
                wallet_id=self.wallet_id,
                client_id=client_id,
                fact=fact,
                recorded_at=recorded_at or datetime.now(UTC),
                detail=detail,
            )
        )

    async def record_venue_order(self, client_id: str, exchange_id: str) -> None:
        """Keep the first venue order ID of a claimed send, whichever answer showed it.

        Args:
            client_id: Client order ID.
            exchange_id: Kraken's transaction ID.
        """
        key = (self.wallet_id, client_id)
        if (
            await self.has_send_claim(client_id)
            and await self.session.get(LiveWalletReservationFact, (*key, "accepted")) is None
        ):
            self.record_fact(client_id, "accepted", {"exchange_id": exchange_id})
            await self.session.flush()

    async def require_resolved_account(self, account_id: str) -> None:
        """Refuse a new account while orders sent to another one are unresolved.

        A late acceptance counts as unresolved until an operator releases it.

        Args:
            account_id: Account identity reported by Kraken for the current key.
        """
        mismatched = tuple(
            client_id
            for client_id, item in (await self.reservations(include_late=True)).items()
            if item.send is not None and item.send.account_id != account_id
        )
        if mismatched:
            raise WalletAccountChangedError(mismatched)

    async def require_sole_account(self, account_id: str) -> None:
        """Refuse when another live wallet trades on this Kraken account.

        The caller holds a lock on the account. The wallet that observed the
        account first keeps it while it is active on that account, or while any
        order it sent there is still counted.

        Args:
            account_id: Account identity reported by Kraken.
        """
        others = await self.session.scalars(
            select(LiveWalletObservation.wallet_id)
            .where(
                LiveWalletObservation.account_id == account_id,
                LiveWalletObservation.wallet_id != self.wallet_id,
            )
            .distinct()
        )
        for wallet_id in others.all():
            if await LiveWalletStore(self.session, wallet_id)._uses_account(account_id):
                raise WalletAccountSharedError("Kraken account already backs another live wallet")

    async def _uses_account(self, account_id: str) -> bool:
        """Check whether this wallet can still add exposure to an account.

        An unreleased late acceptance keeps the account, as an open order does.
        """
        latest = await self.session.scalar(
            select(LiveWalletObservation.account_id)
            .where(
                LiveWalletObservation.wallet_id == self.wallet_id,
                LiveWalletObservation.account_id.is_not(None),
            )
            .order_by(LiveWalletObservation.id.desc())
            .limit(1)
        )
        if latest == account_id and await self.session.scalar(
            select(_live_kraken_wallet(self.wallet_id))
        ):
            return True
        return any(
            item.send is not None and item.send.account_id == account_id
            for item in (await self.reservations(include_late=True)).values()
        )

    def _accepted_event(self, client_id: str) -> ColumnElement[bool]:
        """Include event-only adoptions that predate fenced wallet acceptance."""
        return self._venue_order_event(client_id, ("order_accepted",))

    def _venue_order_event(self, client_id: str, event_types: Sequence[str]) -> ColumnElement[bool]:
        """Match this wallet's Kraken events of these types that name a venue order."""
        return and_(
            VenueEvent.wallet_public_id == self.wallet_id,
            VenueEvent.client_order_id == client_id,
            VenueEvent.exchange == _VENUE,
            VenueEvent.event_type.in_(event_types),
            VenueEvent.exchange_order_id.is_not(None),
        )

    @classmethod
    async def record_acceptance(
        cls, repository: SQLAlchemyRepository, row: VenueEventInsertRow
    ) -> bool:
        """Commit acceptance, returning whether it contradicts a negative closure.

        A retry after an uncertain commit must match the wallet and venue ID.
        Legacy orders without claims retain the event as their durable evidence.
        Serialize acceptance retries for both active and inactive wallets. Only
        an active wallet needs the send fence and its reservation updated.

        Args:
            repository: Executor repository supplying the wallet writer.
            row: Acceptance event prepared by the executor.

        Returns:
            Whether an operator must resolve a premature closure.
        """
        wallet_id = str(UUID(row["wallet_public_id"]))
        client_id = row["client_order_id"]
        exchange_id = row["exchange_order_id"]
        if not client_id or not exchange_id:
            raise ValueError("Kraken acceptance requires client and venue order IDs")
        row = {**row, "wallet_public_id": wallet_id}
        async with repository.live_wallet_writer(f"kraken-acceptance:{wallet_id}") as session:
            store = cls(session, wallet_id)
            live = await session.scalar(select(_live_kraken_wallet(wallet_id)))
            if live:
                await repository._acquire_execution_fence_lock(session, wallet_id)
            await session.execute(select(LiveWalletReservation.wallet_id).limit(1))
            if live:
                await store.record_venue_order(client_id, exchange_id)
            recorded = exists().where(
                store._accepted_event(client_id), VenueEvent.exchange_order_id == exchange_id
            )
            if not await session.scalar(select(recorded)):
                await repository.insert_venue_event_in_transaction(session, row)
            late = await store.has_late_acceptance(client_id)
            await session.commit()
        return late

    async def has_late_acceptance(self, client_id: str | None = None) -> bool:
        """Check the durable submit block for the wallet or a specific order."""
        query = unresolved_late_acceptances().where(
            LiveWalletReservationFact.wallet_id == self.wallet_id
        )
        if client_id is not None:
            query = query.where(LiveWalletReservationFact.client_id == client_id)
        return bool(await self.session.scalar(select(query.exists())))

    @staticmethod
    async def record_rejection(
        repository: SQLAlchemyRepository, session: AsyncSession, row: VenueEventInsertRow
    ) -> None:
        """Commit the first rejection under the caller's absence fence.

        The same transaction queues its REJECTED publication as the
        ``reject_queued`` fact, so a crash or a lost commit reply cannot lose
        it: :meth:`unpublished_rejections` finds it until
        :meth:`record_rejection_published` marks it delivered. The caller's
        fence guarantees a send claim, so the reservation exists.
        """
        wallet_id = str(UUID(row["wallet_public_id"]))
        row = {**row, "wallet_public_id": wallet_id}
        rejected = exists().where(
            VenueEvent.wallet_public_id == wallet_id,
            VenueEvent.exchange == row["exchange"],
            VenueEvent.client_order_id == row["client_order_id"],
            VenueEvent.event_type == "order_rejected",
        )
        if not await session.scalar(select(rejected)):
            client_id = row["client_order_id"]
            if client_id is None:
                raise ValueError("Kraken rejection requires a client order ID")
            LiveWalletStore(session, wallet_id).record_fact(client_id, _REJECTION_QUEUED)
            await repository.insert_venue_event_in_transaction(session, row)
        await session.commit()

    async def unpublished_rejections(
        self, client_id: str | None = None, *, queued_before: datetime | None = None
    ) -> list[str]:
        """List committed rejections whose REJECTED publication is not confirmed.

        Args:
            client_id: Only check this client order ID.
            queued_before: Only list rejections queued before this time.

        Returns:
            Client order IDs, oldest rejection first.
        """
        queued = aliased(LiveWalletReservationFact)
        published = exists().where(
            LiveWalletReservationFact.wallet_id == queued.wallet_id,
            LiveWalletReservationFact.client_id == queued.client_id,
            LiveWalletReservationFact.fact == _REJECTION_PUBLISHED,
        )
        query = select(queued.client_id).where(
            queued.wallet_id == self.wallet_id,
            queued.fact == _REJECTION_QUEUED,
            ~published,
        )
        if client_id is not None:
            query = query.where(queued.client_id == client_id)
        if queued_before is not None:
            query = query.where(queued.recorded_at < queued_before)
        return list(await self.session.scalars(query.order_by(queued.recorded_at)))

    async def has_terminal_report(self, client_id: str) -> bool:
        """Check for any record that Kraken finished the order.

        A filled order writes no ``order_terminal`` event, and Kraken can report
        a terminal order without a usable executed quantity. So a filled fill,
        an ``unusable_report`` fact and a closed current order or command row
        count as well as the ``terminal`` fact and a terminal event.

        Args:
            client_id: Client order ID.

        Returns:
            Whether the order is known to be finished at the venue.
        """
        facts = await self.session.scalar(
            select(
                exists().where(
                    LiveWalletReservationFact.wallet_id == self.wallet_id,
                    LiveWalletReservationFact.client_id == client_id,
                    LiveWalletReservationFact.fact.in_(("terminal", "unusable_report")),
                )
            )
        )
        if facts:
            return True
        terminal_event = or_(
            VenueEvent.event_type == "order_terminal",
            and_(VenueEvent.event_type == "fill_observed", VenueEvent.status == "filled"),
        )
        closed_rows = (
            (Order, Order.status.in_(("closed", "canceled", "expired")), Order.known_to),
            (
                TradeCommand,
                TradeCommand.status.in_(("filled", "cancelled", "expired")),
                TradeCommand.known_to,
            ),
        )
        return bool(
            await self.session.scalar(
                select(
                    or_(
                        exists().where(
                            self._venue_order_event(client_id, VENUE_ORDER_EVENT_TYPES),
                            terminal_event,
                        ),
                        *(
                            exists().where(
                                model.wallet_public_id == self.wallet_id,
                                model.client_order_id == client_id,
                                where_current_revision(known_to),
                                closed,
                            )
                            for model, closed, known_to in closed_rows
                        ),
                    )
                )
            )
        )

    @classmethod
    async def record_rejection_published(
        cls, repository: SQLAlchemyRepository, wallet_id: str, client_id: str
    ) -> None:
        """Mark a queued rejection delivered, for an active or a retired wallet.

        Args:
            repository: Executor repository supplying the wallet writer.
            wallet_id: Canonical public ID of the wallet.
            client_id: Client order ID with a ``reject_queued`` fact.
        """
        async with repository.live_wallet_writer(wallet_id) as session:
            await session.execute(select(LiveWalletReservation.wallet_id).limit(1))
            key = (wallet_id, client_id, _REJECTION_PUBLISHED)
            if await session.get(LiveWalletReservationFact, key) is None:
                cls(session, wallet_id).record_fact(client_id, _REJECTION_PUBLISHED)
            await session.commit()

    async def has_venue_order(self, client_id: str) -> bool:
        """Check whether the executor ever stored a venue order ID for this client ID.

        This backs up the ``accepted`` fact with the executor's own records. A
        fill or terminal event that names a venue order proves acceptance as
        well, so it protects a filled order from a negative closure.

        Args:
            client_id: Client order ID.

        Returns:
            Whether an order, command or venue event carries a venue ID.
        """
        return bool(
            await self.session.scalar(
                select(
                    or_(
                        exists().where(self._venue_order_event(client_id, VENUE_ORDER_EVENT_TYPES)),
                        *(
                            exists().where(
                                model.wallet_public_id == self.wallet_id,
                                model.client_order_id == client_id,
                                model.exchange_order_id.is_not(None),
                            )
                            for model in (Order, TradeCommand)
                        ),
                    )
                )
            )
        )

    async def venue_order_id(self, client_id: str) -> str | None:
        """Return a venue order ID from any record that proves acceptance.

        Args:
            client_id: Client order ID.

        Returns:
            The ID from the ``accepted`` fact or the executor's own records, or None.
        """
        accepted = await self.session.get(
            LiveWalletReservationFact, (self.wallet_id, client_id, "accepted")
        )
        if accepted is not None:
            return str((accepted.detail or {})["exchange_id"])
        named = (
            select(VenueEvent.exchange_order_id).where(
                self._venue_order_event(client_id, VENUE_ORDER_EVENT_TYPES)
            ),
            *(
                select(model.exchange_order_id).where(
                    model.wallet_public_id == self.wallet_id,
                    model.client_order_id == client_id,
                    model.exchange_order_id.is_not(None),
                )
                for model in (Order, TradeCommand)
            ),
        )
        for query in named:
            exchange_id = await self.session.scalar(query.limit(1))
            if exchange_id is not None:
                return exchange_id
        return None

    async def command_failed_before_send(self, client_id: str) -> bool:
        """Check for a command that ended without reaching the send claim.

        Args:
            client_id: Client order ID of a reservation with no send claim.

        Returns:
            Whether its command is durably terminal.
        """
        return bool(
            await self.session.scalar(
                select(
                    exists().where(
                        TradeCommand.wallet_public_id == self.wallet_id,
                        TradeCommand.exchange == _VENUE,
                        TradeCommand.client_order_id == client_id,
                        where_current_revision(TradeCommand.known_to),
                        TradeCommand.status.in_(("failed", "rejected", "cancelled", "expired")),
                        TradeCommand.exchange_order_id.is_(None),
                    )
                )
            )
        )

    async def instruments(self) -> Sequence[tuple[str, str, str, str]]:
        """Resolve Kraken symbols, base currencies and EUR/USD marks as one catalog.

        Returns:
            Instrument ID, native symbol, base and quote of each pair.
        """
        result = await self.session.execute(
            select(Instrument.public_id, Symbol.native_symbol, Symbol.base, Symbol.quote)
            .join(Symbol, Symbol.public_id == Instrument.symbol_public_id)
            .where(
                Instrument.exchange == _VENUE,
                where_current_revision(Instrument.known_to),
                where_current_revision(Symbol.known_to),
                Symbol.quote.in_(("EUR", "USD")),
            )
        )
        return [
            (instrument_id, native, base, str(quote))
            for instrument_id, native, base, quote in result
        ]


def _live_kraken_wallet(wallet_id: str) -> ColumnElement[bool]:
    """Match a current live wallet that has a current Kraken credential."""
    wallet = exists().where(
        Wallet.public_id == wallet_id,
        where_current_revision(Wallet.known_to),
        Wallet.is_paper.is_(False),
    )
    return and_(wallet, exists().where(*_kraken_credential(wallet_id)))


def _kraken_credential(wallet_id: str) -> tuple[ColumnElement[bool], ...]:
    """Select the wallet's current Kraken trading credential without reading its payload."""
    return (
        WalletCredential.wallet_public_id == wallet_id,
        WalletCredential.exchange == _VENUE,
        where_current_revision(WalletCredential.known_to),
        WalletCredential.credential_type == "api_key_secret",
    )


def _wallet_send(started: LiveWalletReservationFact) -> WalletSend:
    """Decode one persisted send claim."""
    detail = started.detail or {}
    return WalletSend(
        str(detail["account_id"]),
        wallet_decimal(detail["quantity"]),
        datetime.fromisoformat(str(detail["deadline"])),
    )


def _reservation(
    row: LiveWalletReservation, facts: dict[str, LiveWalletReservationFact]
) -> WalletReservation:
    """Rebuild the state of one reservation from its facts."""
    started, terminal = facts.get("started"), facts.get("terminal")
    unusable = facts.get("unusable_report")
    send = None if started is None else _wallet_send(started)
    report = None
    if terminal is not None:
        filled = wallet_decimal((terminal.detail or {})["filled"])
        report = WalletTerminal(terminal.recorded_at, filled)
    return WalletReservation(
        row.client_id,
        WalletOrderTerms.from_document(row.intent),
        wallet_decimal(row.upper_eur),
        send,
        report,
        "settled" in facts,
        "accepted" in facts,
        None if unusable is None else unusable.recorded_at,
    )
