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

from sqlalchemy import ColumnElement
from sqlalchemy import String
from sqlalchemy import and_
from sqlalchemy import exists
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.config.credentials import CredentialVersion
from snapper.core.json_types import JsonObject
from snapper.core.live_order_risk import parse_live_risk_setting
from snapper.core.live_wallet_risk import LIVE_WALLET_SETTLEMENT_DELAY_SECONDS
from snapper.core.live_wallet_risk import WalletReservation
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.core.types import ExchangeEnum
from snapper.data.live_wallet_inventory import WalletInventory
from snapper.data.models import Instrument
from snapper.data.models import LiveWalletObservation
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import Order
from snapper.data.models import Setting
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.models import where_current_revision
from snapper.data.order_locks import canonical_wallet
from snapper.data.order_locks import lock_orders
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import current_creates
from snapper.data.order_resolution_store import reopen_released_guard
from snapper.data.order_resolution_store import scoped_events
from snapper.infrastructure.security.encryption import decrypt_if_encrypted

_VENUE = ExchangeEnum.KRAKEN
_VENUE_FACTS = ("accepted", "terminal", "settled", "unusable_report")
_SENT_FACTS = ("started", *_VENUE_FACTS)
_NON_CLAIMABLE_FACTS = (*_SENT_FACTS, "closed")
_VENUE_EVENTS = ("order_accepted", "order_terminal", "fill_observed", "order_submit_unknown")


class WalletAccountSharedError(ValueError):
    """Another live wallet already trades on the same Kraken account."""


class WalletAccountChangedError(ValueError):
    """The wallet's key names another account than its unresolved orders."""


class WalletCredentialChangedError(ValueError):
    """The venue client cannot act for the wallet's current credential revision."""


@dataclass(frozen=True)
class LiveWalletStore(WalletInventory):
    """Session-bound access to one live Kraken wallet."""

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

    async def pin_current_credential(self) -> datetime:
        """Keep the active credential in place and return when its revision began.

        Read the reservations table first to follow the same lock order as
        :meth:`open` and credential rotation.
        """
        await self.session.execute(select(LiveWalletReservation.wallet_id).limit(1))
        return await self._require_credential(None)

    async def _require_credential(self, credential: CredentialVersion | None) -> datetime:
        """Pin the matching revision until the guarded transaction ends.

        A send checks its credential before taking the shared halt lock. A
        sample takes the exclusive halt lock first. PostgreSQL FOR SHARE lets
        both readers pin the same revision without a lock cycle, while an
        update that retires the revision still has to wait.
        """
        query = select(WalletCredential.timestamp).where(*_kraken_credential(self.wallet_id))
        if credential is not None:
            query = query.where(
                WalletCredential.public_id == credential.public_id,
                WalletCredential.timestamp == credential.timestamp,
            )
        matching = await self.session.scalar(query.with_for_update(read=True))
        if matching is None:
            raise WalletCredentialChangedError(
                "Kraken wallet credential changed or is missing. Restart the executor."
            )
        return matching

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

    async def has_closed_fact(self, client_id: str) -> bool:
        """Check whether this reservation already carries a durable closing fact.

        Args:
            client_id: Client order ID in this wallet.

        Returns:
            Whether the reservation has already closed.
        """
        return (
            await self.session.get(LiveWalletReservationFact, (self.wallet_id, client_id, "closed"))
            is not None
        )

    async def has_claimable_reservation(self, client_id: str) -> bool:
        """Check whether an open, unclaimed reservation exists before reading the venue.

        Args:
            client_id: Client order ID in this wallet.

        Returns:
            Whether the reservation exists without send, venue or closing facts.
        """
        return await self._is_reserved_without(client_id, _NON_CLAIMABLE_FACTS)

    async def close_unsent(self, client_id: str) -> bool:
        """Close a reservation whose order never left and stop it from ever leaving.

        The send claim commits under the wallet fence before anything is sent.
        While the caller holds that fence, a missing claim proves that nothing
        was sent, whatever the age of the order and whether or not Kraken
        answers. A claim needs an open reservation, so a late frame cannot send
        it after this either. Any sign of the order at the venue still keeps
        the reservation.

        Args:
            client_id: Client order ID of an order that nobody is about to send.

        Returns:
            Whether the order is closed without ever having been claimed, by
            this call or by an earlier one.
        """
        if not await self.never_sent(client_id):
            return False
        if not await self.has_closed_fact(client_id):
            self.record_fact(client_id, "closed", {"basis": "never_sent"})
            await self.session.flush()
        return True

    async def never_sent(self, client_id: str) -> bool:
        """Check that a reservation exists and nothing shows its order at Kraken.

        Only a caller that holds the wallet fence may take this for proof. Without
        the fence it tells what the ledger says at this moment.

        Args:
            client_id: Client order ID in this wallet.

        Returns:
            Whether the order is reserved without a send claim or venue evidence.
        """
        return await self._is_reserved_without(
            client_id, _SENT_FACTS
        ) and not await self._has_venue_evidence(client_id)

    async def venue_order_recorded(self, client_id: str) -> bool:
        """Check whether :meth:`record_venue_order` has nothing left to store.

        Args:
            client_id: Client order ID in this wallet.

        Returns:
            Whether the order has its venue ID, or has no reservation that could take one.
        """
        return not await self._is_reserved_without(client_id, ("accepted",))

    async def _is_reserved_without(self, client_id: str, facts: Sequence[str]) -> bool:
        """Check in one read that a reservation exists and carries none of the facts."""
        reserved = exists().where(
            LiveWalletReservation.wallet_id == self.wallet_id,
            LiveWalletReservation.client_id == client_id,
        )
        recorded = exists().where(
            LiveWalletReservationFact.wallet_id == self.wallet_id,
            LiveWalletReservationFact.client_id == client_id,
            LiveWalletReservationFact.fact.in_(facts),
        )
        return bool(await self.session.scalar(select(and_(reserved, ~recorded))))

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
                evidence=None if snapshot is None else snapshot.document(),
                spent=snapshot is not None and snapshot.stored_as_spent,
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
        """Keep the first venue order ID of a reservation, whichever answer showed it.

        A reservation that closed without any ID was closed because the order
        never got to Kraken. If Kraken shows the order after all, that proof was
        wrong, so a guard that was released on it closes again in the same
        transaction. The order lock makes this wait for a proof that still runs,
        because that proof may have read the wallet before the ID was here.

        Args:
            client_id: Client order ID.
            exchange_id: Kraken's transaction ID.
        """
        key = (self.wallet_id, client_id)
        if (
            await self.session.get(LiveWalletReservation, key) is None
            or await self.session.get(LiveWalletReservationFact, (*key, "accepted")) is not None
        ):
            return
        self.record_fact(client_id, "accepted", {"exchange_id": exchange_id})
        await self.session.flush()
        if await self.has_closed_fact(client_id):
            dialect = self.session.get_bind().dialect.name
            await lock_orders(self.session, dialect, self.wallet_id, [client_id])
            await reopen_released_guard(
                self.session,
                GuardKey(self.wallet_id, _VENUE, client_id),
                datetime.now(UTC),
                check_replay=False,
            )

    async def require_resolved_account(self, account_id: str) -> None:
        """Refuse a new account while orders sent to another one are unresolved.

        Args:
            account_id: Account identity reported by Kraken for the current key.
        """
        if any(
            item.send is not None and item.send.account_id != account_id
            for item in (await self.reservations()).values()
        ):
            raise WalletAccountChangedError("Unresolved orders belong to another Kraken account")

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
        """Check whether this wallet can still add exposure to an account."""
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
            for item in (await self.reservations()).values()
        )

    async def has_venue_order(self, client_id: str) -> bool:
        """Check whether local records or wallet facts show venue activity for this client ID.

        This backs up the ``accepted`` fact with the executor's own records and
        authenticated reservation facts, matching canonical wallet UUIDs across
        SQLite spelling aliases. The PostgreSQL command and order wallet IDs
        are UUIDs, so project them as text to union with the fact's string ID.

        Args:
            client_id: Client order ID.

        Returns:
            Whether a local order, command row or wallet fact carries venue evidence.
        """
        canonical_id = canonical_wallet(self.wallet_id)
        rows = await self.session.scalars(
            select(Order.wallet_public_id.cast(String))
            .where(
                Order.client_order_id == client_id,
                Order.mode == "live",
                Order.exchange_order_id.is_not(None),
                Order.exchange_order_id != "",
            )
            .union_all(
                select(TradeCommand.wallet_public_id.cast(String)).where(
                    TradeCommand.client_order_id == client_id,
                    TradeCommand.exchange == _VENUE,
                    TradeCommand.mode == "live",
                    TradeCommand.exchange_order_id.is_not(None),
                    TradeCommand.exchange_order_id != "",
                ),
                select(LiveWalletReservationFact.wallet_id).where(
                    LiveWalletReservationFact.client_id == client_id,
                    LiveWalletReservationFact.fact.in_(_VENUE_FACTS),
                ),
            )
        )
        return any(bool(wallet) and canonical_wallet(wallet) == canonical_id for wallet in rows)

    async def command_failed_before_send(self, client_id: str) -> bool:
        """Check that the unique live order command owning this reservation ended unsent.

        Args:
            client_id: Client order ID of a reservation with no send claim.

        Returns:
            Whether the unique live-origin order command is durably terminal without venue proof.
        """
        key = GuardKey(self.wallet_id, _VENUE, client_id)
        commands = await current_creates(self.session, key)
        if len(commands) != 1:
            return False
        command = commands[0]
        return (
            command.origin == "live"
            and command.status in ("failed", "rejected", "cancelled", "expired")
            and not command.exchange_order_id
            and not await self._has_venue_evidence(client_id)
        )

    async def retire_failed_command(self, reservation: WalletReservation) -> bool:
        """Close a reservation whose order command ended before anything was sent.

        Only a caller that holds the wallet fence may do this, because no send
        claim can appear while it does. A frame that comes later finds no open
        reservation and sends nothing.

        Args:
            reservation: Open reservation of this wallet.

        Returns:
            Whether the reservation is closed now and claims nothing any more.
        """
        if reservation.send is not None or reservation.accepted or reservation.settled:
            return False
        if not await self.command_failed_before_send(reservation.client_id):
            return False
        self.record_fact(reservation.client_id, "closed", {"basis": "never_sent"})
        return True

    async def _has_venue_evidence(self, client_id: str) -> bool:
        """Look for any stored sign that Kraken received this order or may have."""
        if await self.has_venue_order(client_id):
            return True
        key = GuardKey(self.wallet_id, _VENUE, client_id)
        return any(
            event.event_type in _VENUE_EVENTS or bool(event.exchange_order_id)
            for event in await scoped_events(self.session, key)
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


async def live_kraken_wallet_ids(session: AsyncSession) -> list[str]:
    """List every active live wallet with an active Kraken credential.

    Args:
        session: Caller-owned session.

    Returns:
        Wallet public IDs in a stable order.
    """
    rows = await session.scalars(
        select(Wallet.public_id)
        .join(WalletCredential, WalletCredential.wallet_public_id == Wallet.public_id)
        .where(
            where_current_revision(Wallet.known_to),
            Wallet.is_paper.is_(False),
            WalletCredential.exchange == _VENUE,
            where_current_revision(WalletCredential.known_to),
            WalletCredential.credential_type == "api_key_secret",
        )
        .distinct()
        .order_by(Wallet.public_id)
    )
    return list(rows)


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
